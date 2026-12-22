create table metas (cliente_id integer primary key, meta decimal(10, 2), ate date, ativo boolean, obs text);
insert into metas values (1, 100.5, '2026-12-31', 1, 'Ana'), (2, 200, '2026-06-30', 0, null), (49999, null, null, null, 'd''água \ x');
create table bagunca (id integer primary key, valor integer);
insert into bagunca values (1, 10), (2, 'dez');
create view resumo as select count(*) as n, sum(meta) as soma from metas;
