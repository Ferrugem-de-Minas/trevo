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

/// The name of a source and its options, from the answers.
fn asked() -> Result<(String, Vec<(String, String)>), String> {
    let name = ask("Name of the database in the queries, such as sales", "")?;
    for (i, (kind, ..)) in KINDS.iter().enumerate() {
        eprintln!("  {} {kind}", i + 1);
    }
    let kind = ask("Which kind", "1")?.parse::<usize>().ok().and_then(|n| KINDS.get(n.wrapping_sub(1)));
    let (_, scheme, port) = *kind.ok_or("there is no such number")?;
    let mut options = vec![];
    let mut add = |name: &str, value: String| options.push((name.to_string(), value));
    let mut user = String::new();
    match scheme {
        "sqlite" => add("url", format!("sqlite:{}", ask("Path of the file", "")?)),
        "file" => add("url", format!("file:{}", ask("Path of the file, or of a folder with them", "")?)),
        "odbc" => {
            add("url", format!("odbc:{}", ask("Connection string, such as DSN=name or Driver={...};Server=...", "")?));
            user = ask("User", "")?;
        }
        "jdbc" => {
            add("url", ask("JDBC URL", "")?);
            add("driver", ask("Path of the JAR of the driver", "")?);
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
            add("url", format!("{scheme}://{host}:{port}/{database}{options}"));
            user = ask("User", "")?;
        }
    }
    if !user.is_empty() {
        add("user", user);
        add("password", password("Password (it is saved encrypted)")?);
    }
    if !matches!(scheme, "mongodb" | "splunk" | "servicenow" | "file") && yes("Allow INSERT, UPDATE and DELETE in it?")? {
        add("writable", "true".into());
    }
    Ok((name, options))
}

/// One `[sources.name]` of the file. The password is encrypted, unless it comes from a variable.
fn section(name: &str, options: &[(String, String)]) -> Result<String, String> {
    let mut lines = vec![format!("[sources.{name}]")];
    for (option, value) in options {
        let value = match option.as_str() {
            "password" if !value.is_empty() && !value.contains("${") => quoted(&secrets::hide(value)?),
            "writable" => value.clone(),
            "driver" | "include" | "exclude" if value.contains(',') => {
                format!("[{}]", value.split(',').map(|v| quoted(v.trim())).collect::<Vec<_>>().join(", "))
            }
            _ => quoted(value),
        };
        let option = match option.strip_prefix("properties.") {
            Some(property) => format!("properties.{}", quoted(property)),
            None => option.clone(),
        };
        lines.push(format!("{option} = {value}"));
    }
    Ok(lines.join("\n") + "\n")
}

/// The file with one more source, or why it can't be. A file that doesn't exist is an empty one.
pub fn add(path: &str, name: &str, options: &[(String, String)]) -> Result<(), String> {
    let text = existing(path)?;
    let section = section(name, options)?;
    let new = if text.trim().is_empty() { section } else { format!("{}\n\n{section}", text.trim_end()) };
    Config::from_toml(&new)?;
    save(path, &new).map_err(|e| format!("can't write {path}: {e}"))
}

fn existing(path: &str) -> Result<String, String> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(format!("can't read {path}: {e}")),
    }
}

/// How many tables it has.
async fn attempt(name: &str, section: &str) -> Result<usize, String> {
    let engine = Engine::open(&Config::from_toml(section)?, Arc::new(Connector::default())).await?;
    engine.members.get(name).ok_or("the name needs quotes")?.tables.as_ref().map(Vec::len).map_err(String::clone)
}

pub async fn run(path: &str) -> Result<(), String> {
    let text = existing(path)?;
    if !text.trim().is_empty() {
        Config::from_toml(&text).map_err(|e| format!("{path}: {e}"))?;
        eprintln!("Adding databases to {path}.");
    }
    loop {
        let (name, options) = asked()?;
        let keep = match attempt(&name, &section(&name, &options)?).await {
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
            match add(path, &name, &options) {
                Ok(()) => eprintln!("Saved in {path}."),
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
