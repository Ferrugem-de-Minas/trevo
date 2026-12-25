# Trevo

[English](README.md) | **Português**

Uma consulta SQL em vários bancos ao mesmo tempo: PostgreSQL, MySQL/MariaDB, ClickHouse, SQLite, MongoDB, Splunk, ServiceNow,
planilhas, arquivos de texto e qualquer outro que tenha um driver JDBC ou ODBC, como Oracle e SQL Server.
O Trevo é um driver JDBC, então funciona no DBeaver e em outros programas que aceitam drivers JDBC. Para os demais, ele pode ser
[um servidor PostgreSQL](#sem-jdbc-como-um-servidor-postgresql). O motor é escrito em Rust.

```sql
select c.nome, count(*) as visitas, sum(p.total) as gasto
from crm.clientes c                                 -- MySQL
join vendas.pedidos p on p.cliente_id = c.id        -- PostgreSQL
join eventos.acessos a on a.cliente_id = c.id       -- ClickHouse
where c.vip = 1
group by c.nome
```

O nome vem do trevo rodoviário: o lugar onde as estradas se cruzam.

> **O Trevo só lê até você dizer o contrário.** Um banco só aceita INSERT, UPDATE e DELETE com `writable = true`.
> Também é novo: confira números importantes na origem antes de confiar neles.

## Experimentar agora

Dê dois cliques no `trevo-jdbc-….jar` da [última versão](https://github.com/Ferrugem-de-Minas/trevo/releases/latest), ou rode
`java -jar trevo-jdbc-….jar`. Abre uma janela em que você cadastra bancos, escreve consultas, vê o plano delas e exporta o resultado. Ela
também cria um exemplo com três fontes pequenas, então dá para começar sem nenhum banco. Basta o Java 11 ou mais novo.

## Usar no DBeaver

1. Baixe o `trevo-jdbc-….jar` da [última versão](https://github.com/Ferrugem-de-Minas/trevo/releases/latest).
   Ele traz o motor dentro; as notas da versão listam os sistemas em que roda.
2. Escreva um `trevo.toml` com os seus bancos:

   ```toml
   [sources]
   vendas  = "postgres://ana:${SENHA_VENDAS}@db.example.com/vendas"
   crm     = "mysql://ana:${SENHA_CRM}@crm.example.com/crm"
   eventos = "clickhouse://ana:${SENHA_EVENTOS}@ch.example.com/eventos"
   metas   = "sqlite:/home/ana/metas.sqlite"
   ```

   `${NOME}` é uma variável de ambiente, que o programa que carrega o driver precisa enxergar. Você também pode escrever a
   senha direto; nesse caso, deixe o arquivo legível só para você (`chmod 600 trevo.toml`).
3. Em **Banco de dados › Gerenciador de drivers › Novo**, preencha:
   - Nome do driver: `Trevo`
   - Nome da classe: `io.github.ferrugemdeminas.trevo.TrevoDriver`
   - Modelo de URL: `jdbc:trevo:{file}`
   - **Bibliotecas › Adicionar arquivo**: o JAR
4. Crie uma conexão com esse driver e escolha o seu `trevo.toml`.

O `trevo init trevo.toml` escreve o arquivo para você: pergunta sobre cada banco, tenta conectar e guarda a senha criptografada.

No **SQuirreL SQL Client** (5.2, com Java 17), copie o JAR para a pasta `plugins` dele com o nome `trevo.jar` e reinicie. O driver
aparece na lista, e a janela do Trevo no menu dos plugins.

Em Java, basta `DriverManager.getConnection("jdbc:trevo:/caminho/do/trevo.toml")`. Sem arquivo, use `jdbc:trevo:`
com uma propriedade por banco, como `source.vendas` = `postgres://…`. O arquivo também pode estar em um endereço: `jdbc:trevo:https://…/trevo.toml`.

## Nomes

- `fonte.tabela` usa o esquema padrão: `public` no PostgreSQL, o banco da URL no MySQL e no ClickHouse.
- `fonte.esquema.tabela` diz o nome completo.
- Nomes sem aspas viram minúsculas, como no PostgreSQL. Para os outros, escreva `"Itens do Pedido"`.

O SQL é o do [DataFusion](https://datafusion.apache.org/user-guide/sql/), parecido com o do PostgreSQL.

## Como ele fica rápido

O Trevo manda para cada banco o que dá e faz o resto:

- **Só as colunas** que a consulta usa.
- **Filtros** de números, datas, booleanos e texto, com as funções e as contas que lá dão o mesmo resultado. O Trevo filtra de novo, então uma collation diferente no
  banco não muda o resultado.
- **As chaves do join.** Ele lê primeiro a tabela menor e pede ao outro banco só as chaves que combinam, até 5.000.

- **Consultas inteiras.** Quando está tudo no mesmo banco, ele faz sozinho os joins, as agregações, o ORDER BY e o LIMIT,
  desde que isso não possa mudar o resultado.

`explain analyze select …` mostra o que cada banco recebeu. O `explain select …` estima, sem rodar a
consulta, quantas linhas saem de cada etapa e quantas o Trevo manipula até ali. Para isso, cada banco conta o que mandaria, por no máximo 5
segundos; em tabelas com mais de 5 milhões de linhas, o Trevo usa as estatísticas que o banco guarda. `explain_seconds = 0`, no começo do
arquivo, desliga a contagem. Uma condição que só o Trevo confere, como `like '%x%'`, continua sendo um palpite. `run_at_source = false`, no começo do `trevo.toml`, tira os
joins e as agregações dos bancos.

Para mudar isso só em alguns comandos, use `set run_at_source = false`, ou `setRunAtSource(false)` em um comando do Java.

Para escrever uma consulta no SQL do próprio banco, use `remote()`. O resultado entra em joins como qualquer tabela:

```sql
select * from remote('vendas', 'select status, count(*) as n from pedidos group by status')
```

Com `cache_seconds = 60` no começo do arquivo, repetir uma consulta em até um minuto dá o mesmo resultado sem perguntar de novo aos bancos.

Para uma expressão só, use `np('tabela', 'expressão')`, em que a tabela é o nome que ela tem no `from`. Um terceiro argumento converte o tipo:

```sql
select p.id, np('p', 'detalhes->>''cor''') as cor, np('p', 'age(criado_em)', 'text')
from vendas.pedidos p join crm.clientes c on c.id = p.cliente_id
where np('p', 'detalhes ? ''cor''')
```

### Comparado com o UnityJDBC

O [UnityJDBC](https://www.unityjdbc.com) é um driver comercial com o mesmo objetivo. Tempo de cada consulta em milissegundos, então menos é melhor:

| Consulta | Trevo 0.4.6 | UnityJDBC 4.4 |
| --- | ---: | ---: |
| `in (select …)` sobre o outro banco | **23** | 668 |
| Join que precisa de 500 dos 100 mil clientes | **27** | 385 |
| Join de 3 tabelas | **31** | 464 |
| Os 50 maiores pedidos, com o cliente | **190** | 1.916 |
| Join de 1 milhão de linhas, agrupado | **193** | 1.814 |
| Agrupar em um banco só | 68 | 68 |
| Join que devolve 10 linhas | 4,0 | **2,1** |
| Uma linha pela chave | 2,0 | **1,3** |
| Abrir a conexão | 500 a 1.200 | **cerca de 130** |

Para um programa que faz milhares de consultas minúsculas, ou que abre uma conexão para cada uma, o UnityJDBC é mais rápido.

Medido pelo autor do Trevo em dezembro de 2026: 1 milhão de pedidos no PostgreSQL 16, 100 mil clientes e 300 mil chamados no MySQL 8.4, tudo em um computador
(Ryzen 5 5600G, Java 17). Os dois drivers com a configuração de costume, e o UnityJDBC na versão de teste, com as estatísticas das tabelas coletadas. Cada número é a média de duas rodadas, em ordens opostas;
cada rodada usa a mediana de 7 execuções depois de 2 de aquecimento. Os dois deram as mesmas linhas. Em rede, ou com outros bancos e dados, os números mudam.

## Alterar dados

```toml
[sources]
metas = { url = "sqlite:/home/ana/metas.sqlite", writable = true }
```

```sql
insert into metas.resumo (cliente, total)
select c.nome, sum(p.total) from crm.clientes c join vendas.pedidos p on p.cliente_id = c.id group by c.nome;

update metas.resumo set total = 0 where cliente in (select nome from crm.clientes where vip = 0);

insert into metas.resumo (cliente, total) values ('Ana', 10)
on conflict (cliente) do update set total = resumo.total + excluded.total returning cliente, total;

execute on metas create index por_cliente on resumo (cliente);
```

- **Cada comando é uma transação** no banco que ele altera: ou grava tudo, ou nada. Para gravar vários juntos, veja
  [Transações](#transações).
- Quando a condição precisa de dados de outro banco, o Trevo altera as linhas pela chave primária. Se alguma delas
  mudou nesse meio-tempo, o comando falha e nada é gravado.
- **`on conflict` e `returning` funcionam em todo banco que tem transações**, também nos que não têm esses comandos, como Oracle e SQL
  Server. O Trevo faz isso pela chave primária: a tabela precisa ter uma, e o `on conflict` não aceita outras colunas. `on duplicate key update`
  também funciona. Se outra conexão inserir a mesma chave no mesmo instante, o comando falha e nada é gravado: rode de novo.
- `returning` devolve colunas da tabela alterada, e não as do `update … from`. Quando é o banco que escolhe a chave da linha nova,
  funciona no PostgreSQL, MySQL, MariaDB, SQLite, SQL Server e Db2. No JDBC, use `executeQuery` ou `execute`.
- `execute on fonte …` manda o comando como está, no SQL daquele banco.
- O ClickHouse não tem transações: um INSERT que falha no meio deixa o que já foi enviado. UPDATE e DELETE precisam de uma
  condição que o ClickHouse consiga conferir sozinho.
- MongoDB, Splunk e ServiceNow são só para leitura.

## Transações

```sql
begin;
update vendas.pedidos set status = 'pago' where id = 10;
insert into crm.pagamentos (pedido_id, valor) values (10, 250);
commit;
```

Ou os dois bancos gravam, ou nenhum. No JDBC, use `setAutoCommit(false)`, `commit()` e `rollback()` como em qualquer driver.

- **Em um só banco**, funciona em todos os que têm transações. A sua conexão vê o que alterou, e as outras só depois do
  `commit`. Um comando que falha é desfeito sozinho, e a transação continua; se o banco não souber fazer isso, só resta o `rollback`.
- **Entre bancos**, funciona com PostgreSQL, MySQL (5.7.7 ou mais novo) e MariaDB (10.5 ou mais novo). Uma fonte que não pode participar é
  recusada quando você tenta alterá-la, antes de gravar qualquer coisa.
- **O PostgreSQL vem com isso desligado.** O administrador precisa colocar em `max_prepared_transactions` o número de conexões, como
  100, e reiniciar o banco. Uma transação em um só banco não precisa disso.
- **Se o programa ou o computador parar no meio de um `commit`**, o próximo Trevo que abrir as mesmas fontes termina o trabalho, sempre com o
  mesmo resultado em todas. Até lá, as linhas alteradas ficam travadas; por isso, depois de uma queda, você pode rodar
  `trevo recover config.toml`. Precisa ser o mesmo usuário do mesmo computador, com as fontes ainda `writable`: o que está pendente fica na
  pasta `transactions`, ao lado da chave das senhas, ou na de `TREVO_TRANSACTIONS`. Não há senhas nela.
- Enquanto os bancos gravam, outra conexão pode ver a alteração em um deles um instante antes do outro.
- Dentro de uma transação, o que você lê de uma fonte que alterou fica na memória, até 512 MB por tabela, e o `execute on` só
  aceita alterações de linhas: muitos bancos gravam tudo antes de um `create table`. O ClickHouse é recusado, porque não consegue
  desfazer.

## Outras fontes

```toml
[sources.legado]
url = "jdbc:oracle:thin:@db.example.com:1521/ERP"
driver = "/home/ana/drivers/ojdbc11.jar"
user = "ana"
password = "enc:…"
include = ["ERP.*"]

[sources]
loja     = "mongodb://ana:${SENHA_LOJA}@mongo.example.com/loja?authSource=admin"
logs     = "splunk://ana:${SENHA_LOGS}@splunk.example.com:8089/?earliest=-7d"
chamados = "servicenow://ana:${SENHA_CHAMADOS}@acme.service-now.com/?tables=incident,problem"
```

- **Arquivos**: `file:/home/ana/metas.csv`, uma planilha (`xlsx`, `xlsm`, `xlsb`, `xls`, `ods`), em que cada aba é uma tabela, ou uma pasta. São só para leitura.
  Uma célula vazia é NULL. Opções: `header=false`, `delimiter=;`, `encoding=windows-1252`, `decimal=comma` e `types=text`, que lê tudo como texto.
- **ODBC**: `odbc:Driver={PostgreSQL Unicode};Server=db.example.com;Database=vendas`, ou `odbc:DSN=vendas`. O driver precisa estar instalado no sistema.
  Os testes cobrem PostgreSQL e SQLite.
- **Access**: use o [UCanAccess](https://github.com/spannm/ucanaccess), o JAR que termina em `-uber.jar`, com `jdbc:ucanaccess:///home/ana/loja.accdb`.
- **Sybase ASE**: use o [jTDS](https://jtds.sourceforge.net), com `jdbc:jtds:sybase://host:5000/banco`.
- **JDBC**: o driver roda em um processo Java próprio. Os testes cobrem Oracle, SQL Server, Db2, Sybase, Access, Cassandra, H2, HSQLDB e Derby. Os outros
  bancos recebem só o SQL mais simples, e o Trevo faz o resto.
- **Cassandra**: use o [driver JDBC](https://github.com/ing-bank/cassandra-jdbc-wrapper/releases) cujo nome termina em `-bundle.jar`.
  O Cassandra só recebe igualdades e o Trevo faz o resto, então outras condições leem a tabela inteira. Para alterar, use `execute on`.
- **MongoDB**: as colunas vêm dos primeiros 200 documentos. `endereco.cidade` vira `endereco_cidade`, e um array de
  documentos vira uma tabela: `pedidos_itens`, com `parent_id` e `position`. Se um documento seguinte tiver outro tipo no
  campo, é um erro, não um valor errado. O `remote()` recebe `{"aggregate": "pedidos", "pipeline": […]}`.
- **Splunk**: cada índice é uma tabela, com os campos dos eventos mais recentes. Condições em `_time` viram o intervalo da
  busca. O `remote()` recebe uma busca em SPL. `verify=false` aceita um certificado feito pelo próprio servidor.
- **ServiceNow**: sem `tables=`, só as mais comuns aparecem. O `remote()` recebe `incident?active=true^priority=1`.
- O ServiceNow foi testado com um servidor que o imita, não com um real. Se algo não funcionar,
  [abra uma issue](https://github.com/Ferrugem-de-Minas/trevo/issues).

## Configuração

| Opção de uma fonte | O que faz |
| --- | --- |
| `url` | o endereço; só `nome = "url"` é a forma curta |
| `user`, `password` | quando não estão na URL |
| `writable` | `true` permite alterações |
| `include`, `exclude` | quais tabelas aparecem, como `["public.*", "tmp_*"]` |
| `driver`, `class`, `properties` | o JAR, a classe e as propriedades de um driver JDBC |

Uma senha pode ser criptografada com `trevo encrypt`, que mostra um texto começando com `enc:`. A chave fica em
`~/.config/trevo/key` (`%APPDATA%\trevo\key` no Windows), ou vem de uma frase em `TREVO_KEY`, que é como o mesmo arquivo
funciona em outro computador. Isso protege um arquivo que vazou, não um computador invadido.

Funções de outros bancos também funcionam, como `year`, `dateadd`, `iif`, `ifnull`, `len`, `charindex` e `group_concat`. Uma que só
o banco tem, como `to_char` ou `soundex`, roda lá. Para achar a mesma
pessoa com duas grafias, existem `match_text(a, b)`, `match_number(a, b, tolerancia)`, `match_date(a, b, segundos)` e `similarity(a, b)`. Você
pode escrever as suas em SQL:

```toml
[functions]
margem = "($1 - $2) / $1"
```

Uma função pode ter o SQL de cada tipo de banco, ou de uma fonte, e um `sql` opcional para todo o resto:

```toml
[functions]
codigo = { sql = "lpad($1, 8, '0')", at = { postgres = "to_char($1, 'FM00000000')", crm = "lpad($1, 8, '0')" } }
```

Ou em Java, para uma linha (`RowFunction`) ou para um grupo (`AggregateFunction`), compiladas com o JAR do Trevo no classpath:

```java
public class Median implements AggregateFunction {
    private final List<BigDecimal> values = new ArrayList<>();
    public void add(Object value) { if (value != null) values.add((BigDecimal) value); }
    public Object result() { values.sort(null); return values.isEmpty() ? null : values.get(values.size() / 2); }
}
```

```toml
[functions]
mediana = { class = "Median", jar = "/home/ana/funcoes.jar", returns = "decimal(12, 2)", aggregate = true }
```

`returns` é o tipo do resultado. A função precisa dar sempre o mesmo resultado para os mesmos valores.

## Em Java

```java
var source = new TrevoDataSource();      // também é um ConnectionPoolDataSource
source.setFile("/caminho/do/trevo.toml");
try (var connection = source.getConnection()) {
    var trevo = connection.unwrap(TrevoConnection.class);
    trevo.putSource("extra", "sqlite:/tmp/extra.sqlite");   // só nesta conexão
    trevo.refresh("vendas");                                // lê as tabelas de novo
}
```

Uma consulta também pode ser montada em Java, um passo por vez, e juntada com o que o seu programa já tem:

```java
trevo.putTable("escolhidos", qualquerResultSet);         // as linhas de qualquer outro driver, só nesta conexão
var gasto = trevo.table("vendas.pedidos").as("p")
    .join(trevo.table("escolhidos").as("c"), "c.id = p.cliente_id")
    .where("p.total > ?", 100)
    .groupBy("c.nome")
    .select("c.nome", "sum(p.total) as total");
for (Step etapa : gasto.plan()) System.out.println(etapa); // o que ela faria, sem rodar
ResultSet linhas = gasto.execute();
```

Sem arquivo, as opções são propriedades: `source.vendas` = `postgres://…`, `source.vendas.writable` = `true`, `cache_seconds` = `60`.

Um resultado que volta (`TYPE_SCROLL_INSENSITIVE`) guarda na memória do seu programa as linhas que já leu.

## Sem JDBC: como um servidor PostgreSQL

Programas que não têm JDBC, como Metabase, Grafana, Power BI, psql e qualquer coisa em Python, Go ou Node, podem usar o Trevo como se fosse um PostgreSQL só:

```sh
java -jar trevo-jdbc-….jar postgres trevo.toml
# Trevo is a PostgreSQL at 127.0.0.1:5433. To connect: psql postgres://trevo:1d9f…@127.0.0.1:5433/trevo
```

Cada fonte é um schema: `select * from vendas.pedidos`. As tabelas que não estão no schema padrão do banco delas ficam em
`"fonte.schema"`, como em `"vendas.arquivo".pedidos`. Tabelas, colunas e chaves primárias aparecem nas listas desses programas.

| Variável | O quê |
| --- | --- |
| `TREVO_PASSWORD` | a senha; sem ela, uma nova é escrita na tela a cada vez |
| `TREVO_USER` | o único usuário, `trevo` quando não é informado |
| `TREVO_TLS_CERT`, `TREVO_TLS_KEY` | arquivos em PEM, para aceitar conexões criptografadas |

- **Quem conecta pode o mesmo que o seu `trevo.toml`**, inclusive alterar as fontes com `writable = true`. Só este computador alcança o
  endereço, a não ser que você escolha outro: `postgres trevo.toml 0.0.0.0:5433`. Nesse caso, defina uma senha e TLS.
- **As transações** são as [de cima](#transações), com `begin`, `commit` e `rollback`. Como no PostgreSQL, depois de um erro só resta o `rollback`.
  Várias alterações enviadas em um texto só, sem `begin`, são gravadas juntas. `rollback to savepoint` funciona enquanto nada foi alterado depois do savepoint; senão é um erro, e o
  `rollback` desfaz tudo.
- **Não há** `copy`, `listen`, arrays como parâmetros, nem chaves estrangeiras nas listas. Os cursores só andam para a frente. Uma consulta não
  pode ter ao mesmo tempo o catálogo (`pg_catalog`, `information_schema`) e as suas tabelas.
- Aceita até 100 conexões, cada uma com o seu próprio `memory_limit_mb`. Uma nova conexão pode levar um minuto para ver uma tabela criada fora do Trevo.

## Bom saber

- Cada tabela é lida na sua própria transação, exceto em uma fonte que a sua já alterou, então uma consulta entre bancos não vê todos no mesmo instante.
- Uma conexão com PostgreSQL, MySQL ou MariaDB espera até 30 segundos pela próxima consulta, no máximo 4 em cada fonte, fora de
  qualquer transação. Até lá, o banco as conta como conectadas.
- Uma tabela do PostgreSQL (14 ou mais novo) com mais de 100 mil linhas, que um join, um agrupamento ou uma ordenação precise inteira, é lida em partes
  por até 4 conexões, todas vendo o mesmo instante dela. Se o servidor não tiver lugar para mais, uma só lê tudo.
- As tabelas e colunas são lidas ao abrir a conexão. Reconecte, ou chame `refresh`, para ver as novas. Com
  `tables_file = "/home/ana/.cache/tabelas.json"`, no começo do arquivo, elas ficam guardadas ali e a próxima conexão abre sem perguntar aos bancos.
- O Trevo usa até 1 GB de memória. Um join que precisa de mais vai para o disco, o que é mais lento; mude o limite com
  `memory_limit_mb = 4096` no começo do `trevo.toml`.
- Tipos sem equivalente (JSON, arrays, enums, intervalos…) chegam como texto. Um enum é comparado e ordenado como texto, não na ordem em que foi declarado.
- Os operadores de JSON do PostgreSQL funcionam sobre esses textos, de qualquer banco: `->`, `->>`, `#>`, `#>>`, `@>`, `<@`, `?`, `?|` e `?&`. Os de
  listas também: `x = any(lista)`, `lista[1]` (que dá texto), `@>`, `<@`, `&&`, `cardinality(lista)` e `unnest(lista)`. Quem calcula é o Trevo, então as linhas
  vêm até ele. Em um `PreparedStatement` do JDBC, escreva `??` para o operador `?`.
- A média e a divisão de `numeric` têm 4 casas decimais a mais que os valores, com arredondamento. `cast(2.7 as int)` dá 2; para dar 3, use `round`.
- Um número inteiro que não cabe no tipo do resultado é um erro, em `+`, `-`, `*` e `sum`: `cast(x as decimal(38, 0))` dá mais espaço.
- `numeric` sem precisão declarada é arredondado para 20 casas decimais. O `DateTime64` do ClickHouse mantém microssegundos.
- O `TIME` do MySQL vai até 838 horas, então chega como texto. A data `0000-00-00` chega como NULL. O ClickHouse guarda datas de 1900 a 2299 (os tipos `Date` e `DateTime`, menos), e gravar outra é um erro.
- O Oracle guarda um texto vazio, e bytes vazios, como NULL. Um booleano gravado num número de um dígito, `number(1)`, vira 1 ou 0.
- Uma data mais dias ou meses inteiros é uma data, e mais algumas horas, um timestamp.
- As datas do SQLite são o texto gravado no arquivo, e os decimais são ponto flutuante. Um valor que não combina com o tipo
  da coluna é um erro, não um zero.
- Um usuário do ClickHouse com `readonly = 1` não funciona, porque o Trevo manda configurações junto com a consulta. Use `readonly = 2`.
- PostgreSQL e MySQL usam TLS quando o servidor oferece. Para exigir e conferir o certificado, acrescente
  `?sslmode=verify-full` (PostgreSQL) ou `?ssl-mode=VERIFY_IDENTITY` (MySQL). No ClickHouse, use `https://usuario:senha@host:8443/banco`.
- Os parâmetros `?` são enviados como valores, nunca colados no SQL.
- Datas com fuso horário são comparadas pelo instante, mesmo quando cada banco guarda outro fuso. Um `java.sql.Timestamp` passado
  para o `?` vale como esse instante ao lado de uma coluna com fuso, e como a hora do relógio do seu programa ao lado de uma sem fuso.
- Um texto é comparado com um número como número: `'007' = 7`. Quando o texto não é um número, dá erro; use `cast` para comparar como texto.
- O motor roda em um processo próprio, copiado do JAR para a pasta de cache do usuário (`~/.cache/trevo` no Linux).
  Se ele parar, o programa que usa o driver continua.

## Sem Java

```sh
cargo install --git https://github.com/Ferrugem-de-Minas/trevo
trevo demo loja                        # um exemplo, na pasta loja
trevo query trevo.toml "select * from vendas.pedidos limit 5"
trevo postgres trevo.toml              # como um servidor PostgreSQL
```

## Desenvolvimento

```sh
docker compose -f dev/docker-compose.yml up -d --wait
sqlite3 dev/metas.sqlite < dev/fixtures/sqlite.sql
TREVO_TEST_DATABASES=1 cargo test    # o motor
jdbc/test.sh                         # monta o JAR e testa por JDBC, a janela e o SQuirreL
```

| Onde | O quê |
| --- | --- |
| `src/domain/` | tipos, valores e dialetos de SQL; não conhece rede nem os planos do DataFusion |
| `src/application/` | o motor: o que vai para cada banco, escritas, funções, cache |
| `src/infrastructure/` | a configuração, as senhas criptografadas e um conector por tipo de fonte |
| `src/interface/protocol.rs`, `jdbc/src/…/Wire.java` | os dois lados da conversa entre o motor e o driver |
| `src/interface/postgres/` | o servidor PostgreSQL: o protocolo, os tipos e o catálogo |
| `vendor/` | duas bibliotecas de outras pessoas, com menos dependências |
| `jdbc/src/` | o driver JDBC, sem dependências |
| `jdbc/src/…/bridge/` | o processo Java que roda os drivers JDBC dos outros bancos e as suas funções |
| `jdbc/squirrel/` | o plugin do SQuirreL SQL Client |

O `tests/jdbc.rs` precisa dos drivers que o `dev/drivers.sh` baixa, e o `tests/servers.rs` precisa do `dev/servers.yml`. O
[CI](.github/workflows/ci.yml) mostra as variáveis de cada um.

A regra mais importante: **mandar um filtro pode trazer linhas a mais, nunca a menos.** Um teste compara, para cada coluna,
valor e operador, o resultado com e sem o envio do filtro.

O `tests/random.rs` escreve consultas e alterações aleatórias, sobre todos os bancos, e compara cada resultado com o do PostgreSQL
sobre uma cópia dos dados. Um push roda sempre as mesmas; `gh workflow run ci` roda outras, novas, em todos os bancos, sem publicar.
Uma falha mostra a semente: repita com `TREVO_RANDOM_SEED=<semente>`, e `TREVO_RANDOM_QUERIES=1000` roda dez vezes mais.

## Licença

[Apache-2.0](LICENSE). Joins, ordenações e agregações rodam no [Apache DataFusion](https://datafusion.apache.org).
O Trevo não tem relação com o DBeaver nem com o UnityJDBC, e não contém código deles.
