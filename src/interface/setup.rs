//! `trevo init`: asks about each database, tries to connect and writes the file.

use std::io::{BufRead, IsTerminal, Write};
use std::sync::Arc;

use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};

use crate::application::engine::Engine;
use crate::infrastructure::{config::Config, secrets, sources::Connector};

/// Name, how the URL starts, usual port.
const KINDS: [(&str, &str, &str); 11] = [
    ("PostgreSQL", "postgres", "5432"),
    ("MySQL", "mysql", "3306"),
    ("MariaDB", "mariadb", "3306"),
    ("ClickHouse", "clickhouse", "8123"),
    ("MongoDB", "mongodb", "27017"),
    ("Splunk", "splunk", "8089"),
    ("ServiceNow", "servicenow", "443"),
    ("SQLite", "sqlite", ""),
    ("CSV or Excel files", "file", ""),
    ("another one, through its ODBC driver", "odbc", ""),
    ("another one, through its JDBC driver", "jdbc", ""),
];

pub fn ask(question: &str, default: &str) -> Result<String, String> {
    match default {
        "" => eprint!("{question}: "),
        default => eprint!("{question} [{default}]: "),
    }
    let mut line = String::new();
    if std::io::stdin().lock().read_line(&mut line).map_err(|e| e.to_string())? == 0 {
        return Err("the input ended before the last answer; nothing else was written".into());
    }
    let answer = line.trim();
    Ok(if answer.is_empty() { default } else { answer }.to_string())
}

/// Without showing it, if there is somebody typing.
pub fn password(question: &str) -> Result<String, String> {
    if std::io::stdin().is_terminal() {
        rpassword::prompt_password(format!("{question}: ")).map_err(|e| e.to_string())
    } else {
        ask(question, "")
    }
}

fn yes(question: &str) -> Result<bool, String> {
    Ok(ask(&format!("{question} (y/n)"), "n")?.to_lowercase().starts_with('y'))
}

fn quoted(text: &str) -> String {
    toml::Value::String(text.into()).to_string()
}

/// One `[sources.name]` of the file, from the answers.
fn section() -> Result<(String, String), String> {
    let name = ask("Name of the database in the queries, such as sales", "")?;
    for (i, (kind, ..)) in KINDS.iter().enumerate() {
        eprintln!("  {} {kind}", i + 1);
    }
    let kind = ask("Which kind", "1")?.parse::<usize>().ok().and_then(|n| KINDS.get(n.wrapping_sub(1)));
    let (_, scheme, port) = *kind.ok_or("there is no such number")?;
    let mut lines = vec![format!("[sources.{name}]")];
    let mut user = String::new();
    match scheme {
        "sqlite" => lines.push(format!("url = {}", quoted(&format!("sqlite:{}", ask("Path of the file", "")?)))),
        "file" => {
            lines.push(format!("url = {}", quoted(&format!("file:{}", ask("Path of the file, or of a folder with them", "")?))))
        }
        "odbc" => {
            let text = ask("Connection string, such as DSN=name or Driver={...};Server=...", "")?;
            lines.push(format!("url = {}", quoted(&format!("odbc:{text}"))));
            user = ask("User", "")?;
        }
        "jdbc" => {
            lines.push(format!("url = {}", quoted(&ask("JDBC URL", "")?)));
            lines.push(format!("driver = {}", quoted(&ask("Path of the JAR of the driver", "")?)));
            user = ask("User", "")?;
        }
        _ => {
            let host = ask("Host", "localhost")?;
            let port = ask("Port", port)?;
            let database = match scheme {
                "splunk" | "servicenow" => String::new(),
                _ => utf8_percent_encode(&ask("Database", "")?, NON_ALPHANUMERIC).to_string(),
            };
            let options = if scheme == "mongodb" { "?authSource=admin" } else { "" };
            lines.push(format!("url = {}", quoted(&format!("{scheme}://{host}:{port}/{database}{options}"))));
            user = ask("User", "")?;
        }
    }
    if !user.is_empty() {
        lines.push(format!("user = {}", quoted(&user)));
        lines.push(format!("password = {}", quoted(&secrets::hide(&password("Password (it is saved encrypted)")?)?)));
    }
    if !matches!(scheme, "mongodb" | "splunk" | "servicenow" | "file") && yes("Allow INSERT, UPDATE and DELETE in it?")? {
        lines.push("writable = true".into());
    }
    Ok((name, lines.join("\n") + "\n"))
}

/// How many tables it has.
async fn attempt(name: &str, section: &str) -> Result<usize, String> {
    let engine = Engine::open(&Config::from_toml(section)?, Arc::new(Connector::default())).await?;
    engine.members.get(name).ok_or("the name needs quotes")?.tables.as_ref().map(Vec::len).map_err(String::clone)
}

pub async fn run(path: &str) -> Result<(), String> {
    let mut text = match std::fs::read_to_string(path) {
        Ok(text) => {
            Config::from_toml(&text).map_err(|e| format!("{path}: {e}"))?;
            eprintln!("Adding databases to {path}.");
            text
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(format!("can't read {path}: {e}")),
    };
    loop {
        let (name, section) = section()?;
        let keep = match attempt(&name, &section).await {
            Ok(tables) => {
                eprintln!("Connected: {tables} tables.");
                true
            }
            Err(e) => {
                eprintln!("It didn't work: {e}");
                yes("Save it anyway?")?
            }
        };
        if keep {
            let new = if text.is_empty() { section } else { format!("{}\n\n{section}", text.trim_end()) };
            match Config::from_toml(&new) {
                Ok(_) => {
                    save(path, &new).map_err(|e| format!("can't write {path}: {e}"))?;
                    text = new;
                    eprintln!("Saved in {path}.");
                }
                Err(e) => eprintln!("Not saved: {e}"),
            }
        }
        if !yes("Another database?")? {
            return Ok(());
        }
    }
}

/// Only this user can read it, because of the addresses and users in it.
fn save(path: &str, text: &str) -> std::io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)?.write_all(text.as_bytes())
}
