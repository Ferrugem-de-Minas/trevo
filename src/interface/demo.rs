//! `trevo demo`: a small shop in three places, to try queries without having any database.

use std::path::Path;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteSynchronous};
use sqlx::{ConnectOptions, Connection, Executor};

const SALES: &str = "
create table orders (id integer primary key, customer_id integer not null, day date not null, total decimal(10, 2) not null);
create table items (order_id integer not null, line integer not null, product text not null, quantity integer not null,
  price decimal(10, 2) not null, primary key (order_id, line));
with recursive n(i) as (select 1 union all select i + 1 from n where i < 2000)
insert into items select (i - 1) / 2 + 1, (i - 1) % 2 + 1,
  case (i * 7) % 5 when 0 then 'coffee' when 1 then 'cheese' when 2 then 'guava paste' when 3 then 'cake' else 'honey' end,
  i % 4 + 1, 5 + (i * 13) % 40 + 0.5 from n;
insert into orders select order_id, (order_id * 17) % 40 + 1, date('2026-01-01', '+' || ((order_id * 11) % 300) || ' days'),
  sum(quantity * price) from items group by order_id;";

const CRM: &str = "
create table customers (id integer primary key, name text not null, city_id integer not null, email text);
create table cities (id integer primary key, name text not null, state text not null);
insert into cities values (1, 'Belo Horizonte', 'MG'), (2, 'Ouro Preto', 'MG'), (3, 'São Paulo', 'SP'), (4, 'Paraty', 'RJ'), (5, 'Tiradentes', 'MG');
with recursive n(i) as (select 1 union all select i + 1 from n where i < 40)
insert into customers select i, case i % 8 when 0 then 'Ana' when 1 then 'Bruno' when 2 then 'Célia' when 3 then 'Davi'
  when 4 then 'Elisa' when 5 then 'Fábio' when 6 then 'Graça' else 'Hugo' end || ' ' || i, i % 5 + 1,
  case when i % 6 > 0 then 'customer' || i || '@example.com' end from n;";

const GOALS: &str = "state,month,goal\nMG,2026-01-01,4500.00\nMG,2026-02-01,5000.00\nSP,2026-01-01,1500.00\nSP,2026-02-01,1800.00\nRJ,2026-01-01,1200.00\nRJ,2026-02-01,900.50\n";

/// Gives the path of the configuration. Never writes over what is already there.
pub async fn create(folder: &str) -> Result<String, String> {
    let wrong = |e: std::io::Error| format!("can't write in {folder}: {e}");
    std::fs::create_dir_all(folder).map_err(wrong)?;
    let folder_path = std::path::absolute(folder).map_err(wrong)?;
    let config = folder_path.join("trevo.toml");
    if config.exists() {
        return Ok(config.display().to_string());
    }
    for (name, sql) in [("sales.sqlite", SALES), ("crm.sqlite", CRM)] {
        fill(&folder_path.join(name), sql).await?;
    }
    let goals = folder_path.join("goals.csv");
    if goals.exists() {
        return Err(format!("{} already exists", goals.display()));
    }
    std::fs::write(&goals, GOALS).map_err(wrong)?;
    let at = |kind: &str, name: &str| {
        // The characters that mean something in a URL.
        let path = folder_path.join(name).display().to_string().replace('%', "%25").replace('?', "%3F").replace('#', "%23");
        toml::Value::String(format!("{kind}:{path}")).to_string()
    };
    let text = format!(
        "# A small shop in three places. Try:\n#\n#   select c.state, sum(o.total) as total\n#   from sales.orders o join crm.customers p on p.id = o.customer_id join crm.cities c on c.id = p.city_id\n#   group by c.state order by total desc\n\n[sources]\nsales = {}\ncrm = {}\ngoals = {}\n",
        at("sqlite", "sales.sqlite"),
        at("sqlite", "crm.sqlite"),
        at("file", "goals.csv"),
    );
    std::fs::write(&config, text).map_err(wrong)?;
    Ok(config.display().to_string())
}

async fn fill(path: &Path, sql: &str) -> Result<(), String> {
    if path.exists() {
        return Err(format!("{} already exists", path.display()));
    }
    // Nothing to protect in a file that is born now, and a slow disk would take seconds.
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Off)
        .synchronous(SqliteSynchronous::Off);
    let work = async {
        let mut db = options.connect().await?;
        db.execute(sql).await?;
        db.close().await
    };
    work.await.map_err(|e: sqlx::Error| {
        // Half a database would only be in the way of the next attempt.
        let _ = std::fs::remove_file(path);
        format!("can't create {}: {e}", path.display())
    })
}
