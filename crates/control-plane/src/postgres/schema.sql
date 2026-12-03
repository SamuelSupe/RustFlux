CREATE TABLE IF NOT EXISTS rustflux_catalog_v1 (
    kind smallint NOT NULL,
    owner text NOT NULL,
    field text NOT NULL,
    body bytea NOT NULL,
    PRIMARY KEY (kind, owner, field)
);
CREATE SEQUENCE IF NOT EXISTS rustflux_epoch AS bigint NO CYCLE;
INSERT INTO rustflux_catalog_v1 VALUES (0, '', 'warm', convert_to('{"workers":{},"wakes":{}}','UTF8'))
ON CONFLICT DO NOTHING;
CREATE INDEX IF NOT EXISTS rustflux_hint_idx ON rustflux_catalog_v1(field,owner) WHERE kind=1 AND field LIKE 'h:%';
-- Entity clocks are unsigned integers serialized as canonical decimal ASCII.
CREATE INDEX IF NOT EXISTS rustflux_entity_clock_idx ON rustflux_catalog_v1(length(body) DESC,body DESC)
    WHERE field='time' AND kind IN (1,2);
CREATE INDEX IF NOT EXISTS rustflux_stream_receipts_idx ON rustflux_catalog_v1(owner)
    WHERE kind=1 AND field LIKE 'd:%';
CREATE INDEX IF NOT EXISTS rustflux_stream_operations_idx ON rustflux_catalog_v1(owner)
    WHERE kind=1 AND field NOT LIKE 'd:%';
