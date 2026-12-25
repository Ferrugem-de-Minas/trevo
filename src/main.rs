use std::process::ExitCode;

use datafusion::arrow::util::pretty::pretty_format_batches;
use futures::StreamExt;
use trevo::application::engine::{self, Engine, Outcome};
use trevo::infrastructure::{config::Config, secrets, sources};
use trevo::interface::{demo, postgres, protocol, setup};

const USAGE: &str = "Trevo: one SQL query across several databases

  trevo init <config.toml>          ask about your databases and write the file, or add to it
  trevo query <config.toml> <sql>   run a statement and print the result
  trevo postgres <config.toml> [address]
                                    serve the databases as if they were one PostgreSQL, at 127.0.0.1:5433
  trevo recover <config.toml>       end the transactions that a crash left halfway
  trevo demo <folder>               create small databases to try Trevo with, and their file
  trevo encrypt                     encrypt a password, to paste it in the file
  trevo serve                       talk to the JDBC driver over stdin and stdout
  trevo --version";

#[tokio::main]
async fn main() -> ExitCode {
    #[allow(deprecated)] // the same provider sqlx uses
    rustls::crypto::ring::default_provider().install_default().expect("first and only TLS provider");
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match args[..] {
        ["serve"] => protocol::serve(tokio::io::stdin(), tokio::io::stdout()).await.map_err(|e| e.to_string()),
        ["init", path] => setup::run(path).await,
        ["query", config, sql] => query(config, sql).await,
        ["postgres", config] => postgres::serve(config, "127.0.0.1:5433").await,
        ["postgres", config, address] => postgres::serve(config, address).await,
        ["recover", config] => recover(config).await,
        ["demo", folder] => demo::create(folder).await.map(|path| println!("{path}")),
        ["encrypt"] => setup::password("Password").and_then(|p| secrets::hide(&p)).map(|text| println!("{text}")),
        ["--version"] => {
            println!("trevo {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => Err(USAGE.into()),
    };
    sources::wait_for_stops().await;
    match result {
        // tokio reads stdin in a thread that can't be interrupted, so don't wait for it.
        Ok(()) => std::process::exit(0),
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn open(path: &str) -> Result<Engine, String> {
    let text = trevo::infrastructure::config::read(path).await?;
    let engine = Engine::open(&Config::from_toml(&text)?, std::sync::Arc::new(sources::Connector::default())).await?;
    for m in engine.members.all() {
        if let Err(e) = &m.tables {
            eprintln!("warning: source {} is unavailable: {e}", m.name);
        }
    }
    engine.recovered.iter().for_each(|text| eprintln!("{text}"));
    Ok(engine)
}

/// Opening already does it.
async fn recover(path: &str) -> Result<(), String> {
    if open(path).await?.recovered.is_empty() {
        eprintln!("no transaction was waiting");
    }
    Ok(())
}

async fn query(path: &str, sql: &str) -> Result<(), String> {
    let engine = open(path).await?;
    let mut rows = match engine.run(sql, vec![], None).await? {
        Outcome::Rows(rows) => rows,
        Outcome::Changed(count) => {
            eprintln!("{count} rows changed");
            return Ok(());
        }
    };
    let mut count = 0;
    while let Some(batch) = rows.next().await {
        let batch = batch.map_err(engine::message)?;
        count += batch.num_rows();
        println!("{}", pretty_format_batches(&[batch]).map_err(|e| e.to_string())?);
    }
    eprintln!("{count} rows");
    Ok(())
}
