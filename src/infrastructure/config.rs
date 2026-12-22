//! Which databases take part, and how to reach them.

use std::collections::BTreeMap;

use serde::Deserialize;

use crate::application::ports::{Settings, SourceSettings, DEFAULT_MEMORY_MB};

/// The file as it is written.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub sources: BTreeMap<String, Entry>,
    /// Ceiling for joins, sorts and aggregations. A query that needs more fails
    /// instead of taking the whole computer down.
    #[serde(default = "default_memory")]
    pub memory_limit_mb: usize,
    /// False makes Trevo do every join and aggregation itself: less work for the
    /// databases, more data over the network.
    #[serde(default = "yes")]
    pub run_at_source: bool,
}

/// `name = "url"`, or `name = { url = "...", ... }` when there is more to say.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged, expecting = "a source must be a URL or a table with url, writable, include and exclude")]
pub enum Entry {
    Url(String),
    Full(Source),
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Source {
    pub url: String,
    pub writable: bool,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

fn yes() -> bool {
    true
}

fn default_memory() -> usize {
    DEFAULT_MEMORY_MB
}

impl Config {
    pub fn from_toml(text: &str) -> Result<Settings, String> {
        let config: Config = toml::from_str(text).map_err(|e| format!("invalid configuration: {}", e.message()))?;
        config.resolve(|name| std::env::var(name).ok())
    }

    /// Expands `${VARIABLE}` and checks the names.
    pub fn resolve(self, env: impl Fn(&str) -> Option<String>) -> Result<Settings, String> {
        if self.sources.is_empty() {
            return Err("no source configured: add at least one name = \"url\" under [sources]".into());
        }
        let mut sources = BTreeMap::new();
        for (name, entry) in self.sources {
            check_name(&name)?;
            let source = match entry {
                Entry::Url(url) => Source { url, ..Default::default() },
                Entry::Full(source) => source,
            };
            let url = expand(&source.url, &env).map_err(|e| format!("source {name}: {e}"))?;
            let Source { writable, include, exclude, .. } = source;
            sources.insert(name, SourceSettings { url, writable, include, exclude });
        }
        Ok(Settings { sources, memory_limit_mb: self.memory_limit_mb, run_at_source: self.run_at_source })
    }
}

fn check_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let ok = chars.next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if !ok {
        return Err(format!(
            "invalid source name {name:?}: use lowercase letters, digits and _, so that it needs no quotes in SQL"
        ));
    }
    if matches!(name, "trevo" | "information_schema") {
        return Err(format!("the source name {name:?} is reserved"));
    }
    Ok(())
}

fn expand(text: &str, env: &impl Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after.find('}').ok_or("${ without a closing }")?;
        let name = &after[..end];
        let value = env(name).ok_or_else(|| format!("the environment variable {name} is not set"))?;
        // The value goes into a URL, where a password with @ or / would break it.
        out.extend(percent_encoding::utf8_percent_encode(&value, percent_encoding::NON_ALPHANUMERIC));
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(name: &str, url: &str) -> Config {
        Config { sources: [(name.to_string(), Entry::Url(url.to_string()))].into(), memory_limit_mb: 1, run_at_source: true }
    }

    #[test]
    fn expands_and_escapes_variables() {
        let c = config("a", "postgres://u:${PW}@h/db").resolve(|_| Some("p@s/s".into())).unwrap();
        assert_eq!(c.sources["a"].url, "postgres://u:p%40s%2Fs@h/db");
        let e = config("a", "x${PW}").resolve(|_| None).unwrap_err();
        assert_eq!(e, "source a: the environment variable PW is not set");
    }

    #[test]
    fn rejects_bad_names() {
        for name in ["", "Vendas", "a-b", "1a", "trevo"] {
            assert!(config(name, "x").resolve(|_| None).is_err(), "{name}");
        }
    }

    #[test]
    fn a_source_may_say_more_than_its_url() {
        let c = Config::from_toml("[sources]\na = 'x'\nb = { url = 'y', writable = true, exclude = ['tmp_*'] }").unwrap();
        assert!(!c.sources["a"].writable && c.sources["b"].writable);
        assert_eq!(c.sources["b"].exclude, ["tmp_*"]);
        assert!(Config::from_toml("[sources]\na = { url = 'x', writeable = true }").is_err());
    }
}
