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
