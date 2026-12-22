create type situacao as enum ('aberto', 'pago');
create domain dinheiro as numeric(12, 2);
create table pedidos (id bigint primary key, cliente_id int not null, chave uuid not null, total dinheiro not null, criado timestamptz not null);
insert into pedidos select i, 1 + i % 50000, md5(i::text)::uuid, (i % 10000) / 100.0, '2026-01-01+00'::timestamptz + i * interval '1 minute' from generate_series(1, 300000) i;
create index on pedidos (cliente_id);
create index on pedidos (chave);
create table tipos (id int primary key, b boolean, i2 smallint, i8 bigint, f4 real, f8 double precision, n numeric(10, 2), livre numeric,
  d date, t time, ts timestamp, tz timestamptz, txt text, vc varchar(20), ch char(5), bin bytea, u uuid, j jsonb, lista int[], s situacao, intervalo interval);
insert into tipos values
 (1, true, 7, 9007199254740993, 0.1, 0.1, 12.34, 0.33333333333333333333333, '2026-02-28', '13:14:15.123456', '2026-02-28 13:14:15.123456', '2026-02-28 10:14:15.123456-03', 'Ação d''água \ 100%', 'abc', 'ab', '\x00ff', '0b8a3f0e-1111-4222-8333-444455556666', '{"a": 1}', '{1,2}', 'pago', '1 day'),
 (2, false, -7, -1, -1.5, 'NaN', -0.05, 12345678901234567890.5, '1900-01-01', '00:00', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00', '', 'ABC', 'AB', '', '0b8a3f0e-1111-4222-8333-444455556667', 'null', '{}', 'aberto', '0'),
 (3, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null);
create schema "Arquivo";
create table "Arquivo"."Nota Fiscal" ("Número" int, "aspas""dentro" text);
insert into "Arquivo"."Nota Fiscal" values (1, 'x');
create table vazia (id int);
create view pedidos_recentes as select * from pedidos where id > 299990;
analyze;
