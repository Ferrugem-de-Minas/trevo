use testdb
go
create table tipos (id int not null primary key, i2 smallint null, i8 bigint null, f4 real null, f8 float null, n numeric(10, 2) null,
  d date null, ts bigdatetime null, bt bigtime null, dt datetime null, u8 unsigned bigint null, vc varchar(30) null, ch char(5) null, txt text null, bin varbinary(9) null)
go
insert into tipos values (1, 7, 9007199254740993, 0.1, 0.1, 12.34, '2026-02-28', '2026-02-28 13:14:15.123456', '13:14:15.123456', '2026-02-28 13:14:15', 18446744073709551615, 'Acao d''agua \ 100%', 'ab', 'texto', 0x00ff)
insert into tipos values (2, -7, -1, -1.5, -1.5, -0.05, '1900-01-01', '1969-12-31 23:59:59.999999', '23:59:59.999999', '1969-12-31 23:59:59', 0, 'ABC', 'AB', 'x', 0x01)
insert into tipos (id) values (3)
insert into tipos (id, vc, ch) values (4, 'abc', 'ab')
go
create table notas (id int not null primary key, nome varchar(30) null)
go
grant all on tipos to public
grant all on notas to public
go
