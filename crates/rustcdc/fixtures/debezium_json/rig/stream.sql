-- Streamed changes for the debezium_json golden corpus, in this order.
INSERT INTO types (id, c_smallint, c_integer, c_bigint, c_real, c_double, c_numeric,
    c_numeric_free, c_money, c_boolean, c_date, c_timestamptz, c_timestamp, c_timestamp3,
    c_time, c_timetz, c_interval, c_bytea, c_json, c_jsonb, c_uuid, c_text, c_varchar,
    c_char, c_enum, c_text_array, c_int_array, c_bigint_array, c_numeric_array,
    c_bool_array, c_nested_array)
VALUES (2, -32768, -2147483648, -9223372036854775808, -0.5, 1e300, -0.0001,
    -123456789012345678901234567890.123456789, -99.99, false, '1969-12-31',
    '1999-12-31 23:59:59.999999-08', '1900-01-01 00:00:00', '2000-02-29 23:59:59.999',
    '00:00:00', '23:59:59.999999-11:30', '-1 days -02:00:00', '\x', '[]', '{}',
    '00000000-0000-0000-0000-000000000000', E'line\nbreak "quoted" \\ back ü', '', '   ',
    'sad', ARRAY[NULL, '', 'NULL', 'with space', E'back\\slash', '{brace}'],
    ARRAY[NULL, -1]::integer[], ARRAY[]::bigint[], ARRAY['NaN', '-0.5']::numeric[],
    ARRAY[NULL, true]::boolean[], ARRAY[[NULL, 2], [3, NULL]]::integer[][]);

-- Special values.
INSERT INTO types (id, c_real, c_double, c_numeric_free, c_date, c_timestamptz, c_timestamp)
VALUES (3, 'NaN', 'Infinity', 'NaN', 'infinity', 'infinity', '-infinity');
INSERT INTO types (id, c_real, c_double, c_date, c_timestamptz)
VALUES (4, '-Infinity', '-Infinity', '-infinity', '-infinity');
INSERT INTO types (id, c_real, c_double, c_numeric_free) VALUES (5, 1e-40, 5e-324, 0);

INSERT INTO types (id, c_timestamp, c_timestamp3, c_time, c_timetz, c_interval, c_numeric,
    c_numeric_array, c_money)
VALUES (7, 'infinity', 'infinity', '24:00:00', '00:00:00+00', '3 mons', 2.5,
    ARRAY[NULL, 1.10]::numeric[], 0);
INSERT INTO types (id, c_timestamp3, c_timestamptz, c_interval)
VALUES (8, '-infinity', '2026-06-15 10:00:00.5+02', '1 day 00:00:00.000001');

INSERT INTO more_types VALUES (1, '192.168.0.1/24', '10.0.0.0/8', '08:00:2b:01:02:03',
    '<a>b</a>', '(1.5,2)', '[1,10)', ARRAY['2026-01-02', NULL]::date[],
    ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11']::uuid[], ARRAY[NULL]::text[], 1.5,
    '13:14:15.123');

-- Every column NULL but the key.
INSERT INTO types (id) VALUES (6);

UPDATE types SET c_integer = 100, c_text = 'changed' WHERE id = 1;
DELETE FROM types WHERE id = 6;

INSERT INTO toasty VALUES (1, repeat('x', 10000), array_fill('t'::text, ARRAY[3000]),
    array_fill(7, ARRAY[3000]), array_fill(9::bigint, ARRAY[3000]),
    decode(repeat('ab', 10000), 'hex'),
    jsonb_build_object('k', repeat('z', 10000)), 'first');
UPDATE toasty SET note = 'second' WHERE id = 1;
DELETE FROM toasty WHERE id = 1;

INSERT INTO toasty_full VALUES (1, repeat('y', 10000), array_fill('u'::text, ARRAY[3000]),
    array_fill(8, ARRAY[3000]), array_fill(6::bigint, ARRAY[3000]),
    decode(repeat('cd', 10000), 'hex'),
    jsonb_build_object('k', repeat('w', 10000)), 'first');
UPDATE toasty_full SET note = 'second' WHERE id = 1;
DELETE FROM toasty_full WHERE id = 1;

INSERT INTO nokey VALUES ('k', 1);
INSERT INTO composite VALUES (2, 'y', 'v1');
UPDATE composite SET v = 'v2' WHERE a = 2;
UPDATE composite SET b = 'z' WHERE a = 2;

BEGIN;
SELECT pg_logical_emit_message(true, 'audit', 'transactional hello');
INSERT INTO composite VALUES (3, 'm', 'with message');
COMMIT;
SELECT pg_logical_emit_message(false, 'audit', 'non-transactional hello');
SELECT pg_logical_emit_message(false, 'bin', '\x00ff'::bytea);

TRUNCATE nokey;
