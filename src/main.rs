use std::process::ExitCode;

use datafusion::arrow::util::pretty::pretty_format_batches;
use futures::StreamExt;
use trevo::application::engine::{self, Engine};
use trevo::infrastructure::{config::Config, sources};
use trevo::interface::protocol;

const USAGE: &str = "Trevo: one SQL query across several databases

  trevo query <config.toml> <sql>   run a query and print the result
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
        ["query", config, sql] => query(config, sql).await,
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

async fn query(path: &str, sql: &str) -> Result<(), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("can't read {path}: {e}"))?;
    let engine = Engine::open(&Config::from_toml(&text)?, std::sync::Arc::new(sources::Connector::default())).await?;
    for m in engine.members.all() {
        if let Err(e) = &m.tables {
            eprintln!("warning: source {} is unavailable: {e}", m.name);
        }
    }
    let mut rows = engine.query(sql, vec![], None).await?;
    let mut count = 0;
    while let Some(batch) = rows.next().await {
        let batch = batch.map_err(engine::message)?;
        count += batch.num_rows();
        println!("{}", pretty_format_batches(&[batch]).map_err(|e| e.to_string())?);
    }
    eprintln!("{count} rows");
    Ok(())
}
