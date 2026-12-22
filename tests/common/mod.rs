//! What the tests against real databases share.
#![allow(dead_code)]

use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::ScalarValue;
use futures::StreamExt;
use trevo::application::engine::{message, Engine};
use trevo::infrastructure::{config::Config, sources::Connector};

/// dev/trevo.toml after a change. `None` without TREVO_TEST_DATABASES.
pub async fn configured(change: impl Fn(&str) -> String) -> Option<Engine> {
    if std::env::var("TREVO_TEST_DATABASES").is_err() {
        return None;
    }
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = change(&std::fs::read_to_string("dev/trevo.toml").unwrap());
    let engine = Engine::open(&Config::from_toml(&config).unwrap(), &Connector).await.unwrap();
    for m in engine.members.values().filter(|m| m.name != "fora") {
        assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
    }
    Some(engine)
}

pub async fn run(e: &Engine, sql: &str, params: Vec<ScalarValue>) -> Result<Vec<RecordBatch>, String> {
    let mut stream = e.query(sql, params, None).await?;
    let mut out = vec![];
    while let Some(b) = stream.next().await {
        out.push(b.map_err(message)?);
    }
    Ok(out)
}

/// Rows as "a|b|c", with NULL as "∅".
pub async fn rows(e: &Engine, sql: &str) -> Vec<String> {
    text(&run(e, sql, vec![]).await.unwrap_or_else(|err| panic!("{sql}: {err}")))
}

pub fn text(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = vec![];
    for b in batches {
        for i in 0..b.num_rows() {
            let cell = |c: &Arc<dyn Array>| if c.is_null(i) { "∅".into() } else { array_value_to_string(c, i).unwrap() };
            out.push(b.columns().iter().map(cell).collect::<Vec<_>>().join("|"));
        }
    }
    out
}

pub async fn error(e: &Engine, sql: &str) -> String {
    run(e, sql, vec![]).await.expect_err(sql)
}
