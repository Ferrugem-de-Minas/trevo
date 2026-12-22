set names utf8mb4;
create table clientes (id int primary key, nome varchar(80) not null, chave char(36) not null, vip tinyint(1) not null) character set utf8mb4;
insert into clientes values (1, 'Ana', '00000000-0000-0000-0000-000000000000', 1), (2, 'ana', 'c4ca4238-a0b9-2382-0dcc-509a6f75849b', 0), (3, 'José', 'nada', 2), (49999, 'Zé d''Ávila \\ Cia', 'eccbc87e-4b5c-e2fe-2830-8fd9f2a7baf3', 0);
create table tipos (id int primary key, i1 tinyint, u1 tinyint unsigned, i8 bigint, u8 bigint unsigned, f4 float, f8 double, n decimal(10, 2),
  b bit(1), b9 bit(9), d date, t time, dt datetime(6), ts timestamp(6) null, y year, txt text, e enum('a', 'B'), bin varbinary(10), j json);
set sql_mode = '';
insert into tipos values
 (1, 127, 255, 9007199254740993, 18446744073709551615, 0.1, 0.1, 12.34, 1, 257, '2026-02-28', '13:14:15', '2026-02-28 13:14:15.123456', '2026-02-28 13:14:15.123456', 2026, 'Ação 😀', 'B', x'00ff', '{"a": 1}'),
 (2, -128, 0, -1, 0, -1.5, -0.0, -0.05, 0, 0, '1900-01-01', '-100:00:00', '1969-12-31 23:59:59.999999', null, 1999, '', 'a', '', 'null'),
 (3, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
 (4, 0, 0, 0, 0, 0, 0, 0, 0, 0, '0000-00-00', '00:00:00', '0000-00-00 00:00:00', null, 2000, 'x', 'a', 'x', '[]');
