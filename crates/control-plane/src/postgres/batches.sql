ALTER TABLE rustflux_catalog_v1
    ADD COLUMN batch_shard integer,
    ADD COLUMN batch_sequence numeric,
    ADD COLUMN batch_raw boolean,
    ADD COLUMN batch_compute boolean;

-- Queue indexes work for both inline and table-indexed compute plans.
CREATE FUNCTION rustflux_index_batch() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE doc json;
BEGIN
    doc := replace(convert_from(NEW.body,'UTF8'), chr(92)||'u0000', chr(92)||'ufffd')::json;
    NEW.batch_shard := split_part(NEW.field,':',2)::integer;
    NEW.batch_sequence := split_part(NEW.field,':',3)::numeric;
    NEW.batch_raw := (doc->>'raw') IS NOT NULL;
    NEW.batch_compute := (doc->>'compute') IS NOT NULL;
    RETURN NEW;
END $$;

CREATE TRIGGER rustflux_index_batch BEFORE INSERT OR UPDATE OF body ON rustflux_catalog_v1
    FOR EACH ROW WHEN (NEW.kind=1 AND NEW.field LIKE 'b:%')
    EXECUTE FUNCTION rustflux_index_batch();
UPDATE rustflux_catalog_v1 SET body=body WHERE kind=1 AND field LIKE 'b:%';

CREATE INDEX rustflux_batch_raw_idx ON rustflux_catalog_v1(owner,batch_shard,batch_sequence)
    WHERE kind=1 AND batch_raw;
CREATE INDEX rustflux_batch_compute_idx ON rustflux_catalog_v1(owner,batch_shard,batch_sequence)
    WHERE kind=1 AND batch_compute;
CREATE INDEX rustflux_stream_summary_idx ON rustflux_catalog_v1(owner,field)
    WHERE kind=1 AND field NOT LIKE 'd:%' AND field NOT LIKE 'b:%';
