DROP TABLE IF EXISTS shards CASCADE;

CREATE TABLE shards (
    id BIGINT,
    value VARCHAR
) PARTITION BY HASH (id);

-- DROP TABLE IF EXISTS shard_0;
CREATE TABLE shard_0 PARTITION OF shards FOR VALUES WITH (MODULUS 5, REMAINDER 0);
-- DROP TABLE IF EXISTS shard_1;
CREATE TABLE shard_1 PARTITION OF shards FOR VALUES WITH (MODULUS 5, REMAINDER 1);
-- DROP TABLE IF EXISTS shard_2;
CREATE TABLE shard_2 PARTITION OF shards FOR VALUES WITH (MODULUS 5, REMAINDER 2);
-- DROP TABLE IF EXISTS shard_3;
CREATE TABLE shard_3 PARTITION OF shards FOR VALUES WITH (MODULUS 5, REMAINDER 3);
-- DROP TABLE IF EXISTS shard_4;
CREATE TABLE shard_4 PARTITION OF shards FOR VALUES WITH (MODULUS 5, REMAINDER 4);


INSERT INTO shards SELECT generate_series(1, 500), 'value';

SELECT * FROM shard_0 ORDER BY id LIMIT 10;
SELECT * FROM shard_1 ORDER BY id LIMIT 10;
SELECT * FROM shard_2 ORDER BY id LIMIT 10;
SELECT * FROM shard_3 ORDER BY id LIMIT 10;
SELECT * FROM shard_4 ORDER BY id LIMIT 10;

-- The same for text and uuid keys: test_pg_text_hash and test_pg_uuid_hash.
DROP TABLE IF EXISTS text_shards CASCADE;

CREATE TABLE text_shards (id TEXT) PARTITION BY HASH (id);

CREATE TABLE text_shard_0 PARTITION OF text_shards FOR VALUES WITH (MODULUS 5, REMAINDER 0);
CREATE TABLE text_shard_1 PARTITION OF text_shards FOR VALUES WITH (MODULUS 5, REMAINDER 1);
CREATE TABLE text_shard_2 PARTITION OF text_shards FOR VALUES WITH (MODULUS 5, REMAINDER 2);
CREATE TABLE text_shard_3 PARTITION OF text_shards FOR VALUES WITH (MODULUS 5, REMAINDER 3);
CREATE TABLE text_shard_4 PARTITION OF text_shards FOR VALUES WITH (MODULUS 5, REMAINDER 4);

INSERT INTO text_shards VALUES
    (''), ('a'), ('42'), ('ab'), ('abc'), ('abcd'), ('acme'), ('abcde'), ('abcdefg'),
    ('abcdefgh'), ('abcdefghi'), ('tenant_42'), ('日本語'), ('abcdefghijk'),
    ('abcdefghijkl'), ('abcdefghijklm'), ('héllo wörld'), ('the quick brown fox jumps');

SELECT tableoid::regclass AS shard, id FROM text_shards ORDER BY octet_length(id), id;

DROP TABLE IF EXISTS uuid_shards CASCADE;

CREATE TABLE uuid_shards (id UUID) PARTITION BY HASH (id);

CREATE TABLE uuid_shard_0 PARTITION OF uuid_shards FOR VALUES WITH (MODULUS 5, REMAINDER 0);
CREATE TABLE uuid_shard_1 PARTITION OF uuid_shards FOR VALUES WITH (MODULUS 5, REMAINDER 1);
CREATE TABLE uuid_shard_2 PARTITION OF uuid_shards FOR VALUES WITH (MODULUS 5, REMAINDER 2);
CREATE TABLE uuid_shard_3 PARTITION OF uuid_shards FOR VALUES WITH (MODULUS 5, REMAINDER 3);
CREATE TABLE uuid_shard_4 PARTITION OF uuid_shards FOR VALUES WITH (MODULUS 5, REMAINDER 4);

INSERT INTO uuid_shards VALUES
    ('00000000-0000-0000-0000-000000000000'), ('01890a5d-ac96-774b-bcce-b302099a8057'),
    ('123e4567-e89b-12d3-a456-426614174000'), ('3f2504e0-4f89-11d3-9a0c-0305e82c3301'),
    ('550e8400-e29b-41d4-a716-446655440000'), ('6ba7b810-9dad-11d1-80b4-00c04fd430c8'),
    ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), ('c9bf9e57-1685-4c89-bafb-ff5af830be8a'),
    ('f47ac10b-58cc-4372-a567-0e02b2c3d479'), ('ffffffff-ffff-ffff-ffff-ffffffffffff');

SELECT tableoid::regclass AS shard, id FROM uuid_shards ORDER BY id;
