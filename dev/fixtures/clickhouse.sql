CREATE TABLE eventos.acessos (cliente_id UInt32, pagina LowCardinality(String), quando DateTime, ms Float64) ENGINE = MergeTree ORDER BY cliente_id;
INSERT INTO eventos.acessos SELECT number % 50000 + 1, concat('/p', toString(number % 10)), toDateTime('2026-01-01 00:00:00', 'UTC') + number, number / 7 FROM numbers(1000000);
CREATE TABLE eventos.tipos (id Int32, b Bool, u8 UInt64, i1 Int8, f4 Float32, f8 Float64, n Decimal(10, 2), grande Decimal(60, 5), d Date, d32 Date32, dt DateTime('America/Sao_Paulo'), dt9 DateTime64(9, 'UTC'), txt Nullable(String), lc LowCardinality(Nullable(String)), fs FixedString(4), u UUID, e Enum8('a' = 1, 'b' = 2), lista Array(Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO eventos.tipos VALUES
 (1, true, 18446744073709551615, -128, 0.1, 0.1, 12.34, 12345678901234567890123456789012345678901234567890.12345, '2026-02-28', '1900-01-01', '2026-02-28 13:14:15', '2026-02-28 13:14:15.123456789', 'Ação \\ d\'água', 'x', 'ab', '0b8a3f0e-1111-4222-8333-444455556666', 'b', [1, 2]),
 (2, false, 0, 0, -1.5, nan, -0.05, 0, '1970-01-01', '1970-01-01', '1970-01-02 00:00:00', '1970-01-02 00:00:00', NULL, NULL, '', '00000000-0000-0000-0000-000000000000', 'a', []);
