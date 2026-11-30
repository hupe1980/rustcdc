-- Schema and snapshot rows for the debezium_json golden corpus.
CREATE TYPE mood AS ENUM ('happy', 'sad');

CREATE TABLE types (
    id               integer PRIMARY KEY,
    c_smallint       smallint,
    c_integer        integer,
    c_bigint         bigint,
    c_real           real,
    c_double         double precision,
    c_numeric        numeric(12, 4),
    c_numeric_free   numeric,
    c_money          money,
    c_boolean        boolean,
    c_date           date,
    c_timestamptz    timestamptz,
    c_timestamp      timestamp,
    c_timestamp3     timestamp(3),
    c_time           time,
    c_timetz         timetz,
    c_interval       interval,
    c_bytea          bytea,
    c_json           json,
    c_jsonb          jsonb,
    c_uuid           uuid,
    c_text           text,
    c_varchar        varchar(20),
    c_char           char(3),
    c_enum           mood,
    c_text_array     text[],
    c_int_array      integer[],
    c_bigint_array   bigint[],
    c_numeric_array  numeric[],
    c_bool_array     boolean[],
    c_nested_array   integer[][]
);

-- Unchanged TOAST under DEFAULT identity: an update that does not touch the stored columns.
CREATE TABLE toasty (
    id      integer PRIMARY KEY,
    payload text,
    tags    text[],
    nums    integer[],
    bigs    bigint[],
    blob    bytea,
    doc     jsonb,
    note    text
);
ALTER TABLE toasty ALTER COLUMN payload SET STORAGE EXTERNAL;
ALTER TABLE toasty ALTER COLUMN tags SET STORAGE EXTERNAL;
ALTER TABLE toasty ALTER COLUMN nums SET STORAGE EXTERNAL;
ALTER TABLE toasty ALTER COLUMN bigs SET STORAGE EXTERNAL;
ALTER TABLE toasty ALTER COLUMN blob SET STORAGE EXTERNAL;
ALTER TABLE toasty ALTER COLUMN doc SET STORAGE EXTERNAL;

-- The same under FULL identity, where the before-image is complete.
CREATE TABLE toasty_full (LIKE toasty INCLUDING ALL);
ALTER TABLE toasty_full REPLICA IDENTITY FULL;

-- Types whose Debezium representation the codec must either reproduce or refuse.
CREATE TABLE more_types (
    id           integer PRIMARY KEY,
    c_inet       inet,
    c_cidr       cidr,
    c_macaddr    macaddr,
    c_xml        xml,
    c_point      point,
    c_int4range  int4range,
    c_date_array date[],
    c_uuid_array uuid[],
    c_text_null_array text[],
    c_numeric_scaled numeric(6, 2),
    c_time3      time(3)
);

CREATE TABLE nokey (a text, b integer);

CREATE TABLE composite (a integer, b text, v text, PRIMARY KEY (a, b));

CREATE PUBLICATION cdc_pub FOR TABLE types, more_types, toasty, toasty_full, nokey, composite;

-- Snapshot rows: read by both tools as op "r".
INSERT INTO types (id, c_smallint, c_integer, c_bigint, c_real, c_double, c_numeric,
    c_numeric_free, c_money, c_boolean, c_date, c_timestamptz, c_timestamp, c_timestamp3,
    c_time, c_timetz, c_interval, c_bytea, c_json, c_jsonb, c_uuid, c_text, c_varchar,
    c_char, c_enum, c_text_array, c_int_array, c_bigint_array, c_numeric_array,
    c_bool_array, c_nested_array)
VALUES (1, 7, 99, 9007199254740993, 1.5, 2.25, 12345678.1234, 3.14159265358979323846,
    1234.56, true, '2026-01-02', '2026-01-01 00:01:00+00', '2026-01-01 12:34:56.789012',
    '2026-01-01 12:34:56.789', '13:14:15.123456', '13:14:15.5+02',
    '1 year 2 mons 3 days 04:05:06.5', '\x00ff10', '{"a": 1}', '{"b": [1, 2]}',
    'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'hello', 'world', 'ab', 'happy',
    ARRAY['a,b', 'c"d', 'plain'], ARRAY[1, 2, 3], ARRAY[9007199254740993]::bigint[],
    ARRAY[1.5, 2]::numeric[], ARRAY[true, false], ARRAY[[1, 2], [3, 4]]);
INSERT INTO composite VALUES (1, 'x', 'snap');
