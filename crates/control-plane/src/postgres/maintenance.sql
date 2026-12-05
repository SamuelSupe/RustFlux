ALTER TABLE rustflux_catalog_v1
    ADD COLUMN IF NOT EXISTS dedup_until numeric,
    ADD COLUMN IF NOT EXISTS upload_until numeric,
    ADD COLUMN IF NOT EXISTS group_until numeric,
    ADD COLUMN IF NOT EXISTS garbage boolean,
    ADD COLUMN IF NOT EXISTS wal_live boolean,
    ADD COLUMN IF NOT EXISTS refs_dirty boolean,
    ADD COLUMN IF NOT EXISTS gc_pins text[],
    ADD COLUMN IF NOT EXISTS live_refs text[];

CREATE TABLE IF NOT EXISTS rustflux_receipt_counts (
    owner text PRIMARY KEY, entries bigint NOT NULL CHECK (entries >= 0)
);

-- Maintain derived state even for an older controller writing just the original columns.
CREATE OR REPLACE FUNCTION rustflux_index_body() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE doc json;
BEGIN
    IF (NEW.kind=1 AND NEW.field LIKE 'd:%') OR (NEW.kind=2 AND NEW.field='object') THEN
        -- PostgreSQL text cannot unescape a NUL in an unrelated JSON string.
        -- Only read numbers/flags from this copy; keep the original receipt bytes intact.
        doc := replace(convert_from(NEW.body,'UTF8'), chr(92)||'u0000', chr(92)||'ufffd')::json;
    END IF;
    IF NEW.kind=1 AND NEW.field LIKE 'd:%' THEN
        NEW.dedup_until := (doc->>'until')::numeric;
    ELSIF NEW.kind=2 AND NEW.field='object' THEN
        NEW.upload_until := (doc->>'upload')::numeric;
        NEW.group_until := (doc->'receipt'->>0)::numeric;
        NEW.garbage := (doc->>'garbage')::boolean;
        NEW.wal_live := NEW.upload_until IS NOT NULL OR doc->>'references' IS NOT NULL;
    ELSIF (NEW.kind=1 AND (NEW.field='0' OR NEW.field LIKE 'i:%'
            OR NEW.field LIKE 'b:%' OR NEW.field LIKE 'w:%')) OR (NEW.kind=0 AND NEW.field='restore') THEN
        IF current_setting('rustflux.inline_refs', true) IS DISTINCT FROM 'on' THEN
            NEW.refs_dirty := true;
        END IF;
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION rustflux_count_receipts() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        INSERT INTO rustflux_receipt_counts SELECT owner,count(*) FROM changed
            WHERE kind=1 AND field LIKE 'd:%' GROUP BY owner ORDER BY owner
        ON CONFLICT(owner) DO UPDATE SET entries=rustflux_receipt_counts.entries+EXCLUDED.entries;
    ELSE
        UPDATE rustflux_receipt_counts c SET entries=c.entries-d.n FROM
            (SELECT owner,count(*) n FROM changed WHERE kind=1 AND field LIKE 'd:%' GROUP BY owner) d
            WHERE c.owner=d.owner;
    END IF;
    RETURN NULL;
END $$;

-- Frozen batch/window rows may keep the same bytes when the plan table is renumbered.
CREATE OR REPLACE FUNCTION rustflux_dirty_plans() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE rustflux_catalog_v1 SET refs_dirty=true WHERE kind=1 AND owner=COALESCE(NEW.owner, OLD.owner)
        AND (field LIKE 'b:%' OR field LIKE 'w:%') AND refs_dirty IS NOT TRUE;
    RETURN NULL;
END $$;

DO $$ BEGIN
    IF NOT EXISTS(SELECT FROM pg_trigger WHERE tgrelid='rustflux_catalog_v1'::regclass AND tgname='rustflux_index_body') THEN
        CREATE TRIGGER rustflux_index_body BEFORE INSERT OR UPDATE OF body ON rustflux_catalog_v1
            FOR EACH ROW EXECUTE FUNCTION rustflux_index_body();
        UPDATE rustflux_catalog_v1 SET body=body WHERE (kind=1 AND (field='0' OR field LIKE 'd:%'
            OR field LIKE 'b:%' OR field LIKE 'w:%' OR field LIKE 'i:%'))
            OR (kind=0 AND field='restore') OR (kind=2 AND field='object');
        INSERT INTO rustflux_receipt_counts SELECT owner,count(*) FROM rustflux_catalog_v1
            WHERE kind=1 AND field LIKE 'd:%' GROUP BY owner;
        CREATE TRIGGER rustflux_count_insert AFTER INSERT ON rustflux_catalog_v1 REFERENCING NEW TABLE AS changed
            FOR EACH STATEMENT EXECUTE FUNCTION rustflux_count_receipts();
        CREATE TRIGGER rustflux_count_delete AFTER DELETE ON rustflux_catalog_v1 REFERENCING OLD TABLE AS changed
            FOR EACH STATEMENT EXECUTE FUNCTION rustflux_count_receipts();
        CREATE TRIGGER rustflux_plans_write AFTER INSERT OR UPDATE OF body ON rustflux_catalog_v1
            FOR EACH ROW WHEN (NEW.kind=1 AND NEW.field='plans') EXECUTE FUNCTION rustflux_dirty_plans();
        CREATE TRIGGER rustflux_plans_delete AFTER DELETE ON rustflux_catalog_v1
            FOR EACH ROW WHEN (OLD.kind=1 AND OLD.field='plans') EXECUTE FUNCTION rustflux_dirty_plans();
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS rustflux_stream_deadline ON rustflux_catalog_v1(owner,dedup_until,field) WHERE dedup_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS rustflux_due_keys ON rustflux_catalog_v1(dedup_until,owner,field) WHERE dedup_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS rustflux_upload_deadline ON rustflux_catalog_v1(upload_until,owner) WHERE upload_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS rustflux_group_deadline ON rustflux_catalog_v1(group_until,owner) WHERE group_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS rustflux_garbage_keys ON rustflux_catalog_v1(owner) WHERE garbage;
CREATE INDEX IF NOT EXISTS rustflux_dirty_refs ON rustflux_catalog_v1(owner,kind,field) WHERE refs_dirty;
CREATE INDEX IF NOT EXISTS rustflux_gc_pins ON rustflux_catalog_v1 USING gin(gc_pins) WHERE gc_pins IS NOT NULL;
CREATE INDEX IF NOT EXISTS rustflux_live_refs ON rustflux_catalog_v1 USING gin(live_refs) WHERE live_refs IS NOT NULL;

-- Spread independent group commits over 256 counter rows. Collect holds the exclusive
-- gate and sees an exact total without walking the 16,384 retained group receipts.
CREATE TABLE IF NOT EXISTS rustflux_group_counts (
    bucket smallint PRIMARY KEY, entries bigint NOT NULL CHECK (entries >= 0)
);
CREATE OR REPLACE FUNCTION rustflux_count_group() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE slot smallint;
BEGIN
    IF TG_OP='DELETE' OR (TG_OP='UPDATE' AND NEW.group_until IS NULL) THEN
        slot := get_byte(sha256(convert_to(OLD.owner,'UTF8')),0);
        UPDATE rustflux_group_counts SET entries=entries-1 WHERE bucket=slot;
    ELSE
        slot := get_byte(sha256(convert_to(NEW.owner,'UTF8')),0);
        INSERT INTO rustflux_group_counts VALUES(slot,1)
        ON CONFLICT(bucket) DO UPDATE SET entries=rustflux_group_counts.entries+1;
    END IF;
    RETURN NULL;
END $$;
DO $$ BEGIN
    IF NOT EXISTS(SELECT FROM pg_trigger WHERE tgrelid='rustflux_catalog_v1'::regclass AND tgname='rustflux_group_insert') THEN
        INSERT INTO rustflux_group_counts
            SELECT get_byte(sha256(convert_to(owner,'UTF8')),0), count(*) FROM rustflux_catalog_v1
            WHERE group_until IS NOT NULL GROUP BY 1;
        CREATE TRIGGER rustflux_group_insert AFTER INSERT ON rustflux_catalog_v1
            FOR EACH ROW WHEN (NEW.group_until IS NOT NULL) EXECUTE FUNCTION rustflux_count_group();
        CREATE TRIGGER rustflux_group_delete AFTER DELETE ON rustflux_catalog_v1
            FOR EACH ROW WHEN (OLD.group_until IS NOT NULL) EXECUTE FUNCTION rustflux_count_group();
        CREATE TRIGGER rustflux_group_update AFTER UPDATE OF body ON rustflux_catalog_v1
            FOR EACH ROW WHEN ((OLD.group_until IS NULL) <> (NEW.group_until IS NULL)) EXECUTE FUNCTION rustflux_count_group();
    END IF;
END $$;
