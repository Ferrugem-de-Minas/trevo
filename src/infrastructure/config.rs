//! Which databases take part, and how to reach them.

use std::collections::BTreeMap;

use serde::Deserialize;

use super::secrets;
use crate::application::ports::{
    Definition, FunctionSettings, JavaFunction, JdbcSettings, Settings, SourceSettings, DEFAULT_MEMORY_MB,
};
use crate::domain::types::ColType;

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
    /// For how many seconds a repeated query may get the same result without
    /// asking the databases again. A write through Trevo forgets everything.
    #[serde(default)]
    pub cache_seconds: u64,
    /// How long each database may take to count rows for EXPLAIN. Zero uses only
    /// the statistics that it already has.
    #[serde(default = "default_explain")]
    pub explain_seconds: u64,
    /// Where to save the description of the tables, to open faster the next time.
    #[serde(default)]
    pub tables_file: String,
    /// `margin = "($1 - $2) / $1"`
    #[serde(default)]
    pub functions: BTreeMap<String, Function>,
}

/// Its definition in SQL, or a table when there is more to say.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged, expecting = "a function must be a text in SQL or a table with sql, at, class, jar, returns and aggregate")]
pub enum Function {
    Sql(String),
    Full(Definitions),
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Definitions {
    pub sql: String,
    /// The same function in the SQL of each database: `{ oracle = "soundex($1)" }`.
    pub at: BTreeMap<String, String>,
    pub class: String,
    pub jar: Jars,
    pub returns: String,
    pub aggregate: bool,
}

impl Function {
    fn settings(self) -> Result<FunctionSettings, String> {
        let full = match self {
            Function::Sql(body) => return Ok(FunctionSettings { local: Some(Definition::Sql(body)), at: BTreeMap::new() }),
            Function::Full(full) => full,
        };
        let local = match (full.sql.is_empty(), full.class.is_empty()) {
            (false, false) => return Err("it has both sql and class".into()),
            (false, true) => Some(Definition::Sql(full.sql)),
            (true, true) if full.at.is_empty() => return Err("it has no sql, class or at".into()),
            (true, true) => None,
            (true, false) => Some(Definition::Java(JavaFunction {
                jars: full.jar.paths(),
                returns: ColType::parse(&full.returns).ok_or_else(|| {
                    format!("returns must be a type such as text, bigint or decimal(10, 2), not {:?}", full.returns)
                })?,
                class: full.class,
                aggregate: full.aggregate,
            })),
        };
        Ok(FunctionSettings { local, at: full.at })
    }
}

impl Config {
    /// The same options written as pairs, which is how JDBC has them:
    /// `source.sales = postgres://...`, `source.sales.writable = true`,
    /// `source.sales.properties.role = x`, `function.margin = ...`, `cache_seconds = 60`.
    pub fn from_pairs(pairs: &[(String, String)]) -> Result<Settings, String> {
        let mut config = Config::of(BTreeMap::new());
        let mut sources: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        let mut tables: BTreeMap<String, Definitions> = BTreeMap::new();
        for (key, value) in pairs {
            let bad = || format!("the property {key} can't be {value:?}");
            match key.split_once('.') {
                Some(("source", rest)) => {
                    let (name, option) = rest.split_once('.').unwrap_or((rest, "url"));
                    sources.entry(name.into()).or_default().push((option.into(), value.clone()));
                }
                Some(("function", rest)) => match rest.split_once('.') {
                    None => {
                        config.functions.insert(rest.into(), Function::Sql(value.clone()));
                    }
                    Some((name, option)) => {
                        let table = tables.entry(name.to_string()).or_default();
                        match (option, option.strip_prefix("at.")) {
                            ("sql", _) => table.sql = value.clone(),
                            ("class", _) => table.class = value.clone(),
                            ("jar", _) => table.jar = Jars::Many(list(value)),
                            ("returns", _) => table.returns = value.clone(),
                            ("aggregate", _) => table.aggregate = value.trim().parse().map_err(|_| bad())?,
                            (_, Some(place)) => {
                                table.at.insert(place.into(), value.clone());
                            }
                            _ => return Err(format!("unknown property {key}")),
                        }
                    }
                },
                _ => match key.as_str() {
                    "memory_limit_mb" => config.memory_limit_mb = value.trim().parse().map_err(|_| bad())?,
                    "cache_seconds" => config.cache_seconds = value.trim().parse().map_err(|_| bad())?,
                    "explain_seconds" => config.explain_seconds = value.trim().parse().map_err(|_| bad())?,
                    "tables_file" => config.tables_file = value.trim().into(),
                    "run_at_source" => config.run_at_source = value.trim().parse().map_err(|_| bad())?,
                    _ => return Err(format!("unknown property {key}")),
                },
            }
        }
        config.functions.extend(tables.into_iter().map(|(name, table)| (name, Function::Full(table))));
        for (name, options) in sources {
            let source = Source::from_pairs(&options).map_err(|e| format!("source {name}: {e}"))?;
            config.sources.insert(name, Entry::Full(source));
        }
        config.resolve(|name| std::env::var(name).ok())
    }

    /// Only sources; the rest as it is when the file says nothing.
    pub fn of(sources: BTreeMap<String, Entry>) -> Self {
        Self {
            sources,
            memory_limit_mb: DEFAULT_MEMORY_MB,
            run_at_source: true,
            cache_seconds: 0,
            explain_seconds: default_explain(),
            tables_file: String::new(),
            functions: BTreeMap::new(),
        }
    }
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
    /// The JAR of a JDBC driver, or a list when it has several.
    pub driver: Jars,
    pub class: String,
    pub properties: BTreeMap<String, String>,
    pub user: String,
    pub password: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged, expecting = "driver must be the path of a JAR, or a list of them")]
pub enum Jars {
    One(String),
    Many(Vec<String>),
}

impl Jars {
    fn paths(self) -> Vec<String> {
        let paths = match self {
            Jars::One(path) => vec![path],
            Jars::Many(paths) => paths,
        };
        paths.iter().map(|p| home(p)).collect()
    }
}

impl Default for Jars {
    fn default() -> Self {
        Jars::Many(vec![])
    }
}

fn yes() -> bool {
    true
}

fn default_explain() -> u64 {
    5
}

fn default_memory() -> usize {
    DEFAULT_MEMORY_MB
}

/// The text of a configuration: a file, or the address of one.
pub async fn read(location: &str) -> Result<String, String> {
    const MOST: usize = 1024 * 1024;
    if !location.starts_with("http://") && !location.starts_with("https://") {
        return std::fs::read_to_string(home(location)).map_err(|e| format!("can't read {location}: {e}"));
    }
    let wrong = |why: String| format!("can't read the configuration at its address: {why}");
    // Without the URL, which may have a password.
    let plain = |e: reqwest::Error| wrong(e.without_url().to_string());
    let client = reqwest::Client::builder().timeout(std::time::Duration::from_secs(30)).build().map_err(plain)?;
    let mut answer = client.get(location).send().await.and_then(|a| a.error_for_status()).map_err(plain)?;
    let mut body = vec![];
    while let Some(piece) = answer.chunk().await.map_err(plain)? {
        body.extend_from_slice(&piece);
        if body.len() > MOST {
            return Err(wrong("it is too large".into()));
        }
    }
    String::from_utf8(body).map_err(|_| wrong("it is not text".into()))
}

impl Config {
    pub fn from_toml(text: &str) -> Result<Settings, String> {
        let config: Config = toml::from_str(text).map_err(|e| format!("invalid configuration: {}", e.message()))?;
        if config.sources.is_empty() {
            return Err("no source configured: add at least one name = \"url\" under [sources]".into());
        }
        config.resolve(|name| std::env::var(name).ok())
    }

    /// Expands `${VARIABLE}` and checks the names.
    pub fn resolve(self, env: impl Fn(&str) -> Option<String>) -> Result<Settings, String> {
        let tables_file = (!self.tables_file.is_empty()).then(|| home(&self.tables_file).into());
        let mut sources = BTreeMap::new();
        for (name, entry) in self.sources {
            check_name(&name)?;
            let source = match entry {
                Entry::Url(url) => Source { url, ..Default::default() },
                Entry::Full(source) => source,
            };
            let settings = source.settings(&env).map_err(|e| format!("source {name}: {e}"))?;
            sources.insert(name, SourceSettings { tables_file: tables_file.clone(), ..settings });
        }
        let functions = self.functions.into_iter().map(|(name, f)| match f.settings() {
            Ok(settings) => Ok((name.to_lowercase(), settings)),
            Err(e) => Err(format!("function {name}: {e}")),
        });
        let functions = functions.collect::<Result<BTreeMap<_, _>, _>>()?;
        Ok(Settings {
            sources,
            memory_limit_mb: self.memory_limit_mb,
            run_at_source: self.run_at_source,
            explain: std::time::Duration::from_secs(self.explain_seconds),
            cache: std::time::Duration::from_secs(self.cache_seconds),
            functions,
        })
    }
}

impl Source {
    /// Lists are separated by commas.
    fn from_pairs(pairs: &[(String, String)]) -> Result<Self, String> {
        let mut source = Source::default();
        for (key, value) in pairs {
            let text = value.clone();
            match key.as_str() {
                "url" => source.url = text,
                "user" => source.user = text,
                "password" => source.password = text,
                "class" => source.class = text,
                "driver" => source.driver = Jars::Many(list(value)),
                "include" => source.include = list(value),
                "exclude" => source.exclude = list(value),
                "writable" => source.writable = value.trim().parse().map_err(|_| "writable must be true or false")?,
                _ => match key.strip_prefix("properties.") {
                    Some(name) => {
                        source.properties.insert(name.into(), text);
                    }
                    None => return Err(format!("unknown option {key}")),
                },
            }
        }
        if source.url.is_empty() {
            return Err("it has no url".into());
        }
        Ok(source)
    }

    fn settings(self, env: &impl Fn(&str) -> Option<String>) -> Result<SourceSettings, String> {
        let jdbc = self.url.starts_with("jdbc:");
        let driver = self.driver.paths();
        let plain = driver.is_empty() && self.class.is_empty() && self.properties.is_empty();
        if !jdbc && !plain {
            return Err("driver, class and properties are only for URLs that start with jdbc:".into());
        }
        let reveal = |text: &str| secrets::reveal(&expand(text, env, false)?);
        let (user, password) = (reveal(&self.user)?, reveal(&self.password)?);
        let odbc = self.url.starts_with("odbc:");
        let mut url = expand(&self.url, env, !jdbc && !odbc)?;
        let mut properties = BTreeMap::new();
        for (name, value) in &self.properties {
            properties.insert(name.clone(), reveal(value)?);
        }
        if jdbc {
            for (name, value) in [("user", user), ("password", password)] {
                if !value.is_empty() {
                    properties.insert(name.into(), value);
                }
            }
        } else if odbc {
            for (name, value) in [("UID", user), ("PWD", password)] {
                if !value.is_empty() {
                    let safe = !value.contains([';', '{', '}', '=', ' ']);
                    let value = if safe { value } else { format!("{{{}}}", value.replace('}', "}}")) };
                    url = format!("{};{name}={value}", url.trim_end_matches(';'));
                }
            }
        } else if !user.is_empty() || !password.is_empty() {
            let mut parsed = url::Url::parse(&url).map_err(|e| format!("invalid connection URL: {e}"))?;
            let mut set = Ok(());
            if !user.is_empty() {
                set = parsed.set_username(&user);
            }
            if !password.is_empty() {
                set = set.and_then(|_| parsed.set_password(Some(&password)));
            }
            set.map_err(|_| "this kind of URL takes no user or password")?;
            url = parsed.to_string();
        }
        Ok(SourceSettings {
            url,
            writable: self.writable,
            include: self.include,
            exclude: self.exclude,
            tables_file: None,
            jdbc: JdbcSettings { driver, class: self.class, properties },
        })
    }
}

/// `a, b` -> [a, b]
fn list(text: &str) -> Vec<String> {
    text.split(',').map(|p| p.trim().to_string()).filter(|p| !p.is_empty()).collect()
}

/// `~/x` -> `/home/somebody/x`
fn home(path: &str) -> String {
    let home = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE"));
    match (path.strip_prefix("~/"), home) {
        (Some(rest), Ok(home)) => format!("{home}/{rest}"),
        _ => path.to_string(),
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

fn expand(text: &str, env: &impl Fn(&str) -> Option<String>, in_url: bool) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after.find('}').ok_or("${ without a closing }")?;
        let name = &after[..end];
        let value = env(name).ok_or_else(|| format!("the environment variable {name} is not set"))?;
        // The value goes into a URL, where a password with @ or / would break it.
        if !in_url {
            out.push_str(&value);
            rest = &after[end + 1..];
            continue;
        }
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
        Config::of([(name.to_string(), Entry::Url(url.to_string()))].into())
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

    #[test]
    fn pairs_say_the_same_as_the_file() {
        let pairs = |list: &[(&str, &str)]| {
            Config::from_pairs(&list.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>())
        };
        let c = pairs(&[
            ("source.a", "jdbc:x:y"),
            ("source.a.writable", "true"),
            ("source.a.driver", "x.jar, y.jar"),
            ("source.a.properties.a.b", "c"),
            ("function.dobro", "$1 * 2"),
            ("cache_seconds", "5"),
        ])
        .unwrap();
        let a = &c.sources["a"];
        assert!(a.writable && a.jdbc.driver == ["x.jar", "y.jar"] && a.jdbc.properties["a.b"] == "c");
        assert!(
            c.cache.as_secs() == 5
                && c.functions["dobro"]
                    == FunctionSettings { local: Some(Definition::Sql("$1 * 2".into())), ..Default::default() }
        );
        let soundex = |returns| {
            [("source.a", "x"), ("function.som.class", "a.B"), ("function.som.jar", "x.jar"), ("function.som.returns", returns)]
        };
        let Some(Definition::Java(java)) = &pairs(&soundex("decimal(10,2)")).unwrap().functions["som"].local else { panic!() };
        assert!(java.jars == ["x.jar"] && java.returns == ColType::Decimal(10, 2) && !java.aggregate);
        assert!(pairs(&soundex("numero")).is_err());
        for wrong in [("source.a.writeable", "true"), ("source.b.writable", "true"), ("cache", "5"), ("cache_seconds", "x")] {
            assert!(pairs(&[("source.a", "x"), wrong]).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn user_and_password_apart_from_the_url() {
        let toml = "[sources]
            a = { url = 'postgres://h/db', user = 'eu', password = 'p@/${X}' }
            b = { url = 'jdbc:oracle:thin:@h', user = 'eu', password = '${X}', driver = 'o.jar', properties = { k = 'v' } }";
        let c: Config = toml::from_str(toml).unwrap();
        let c = c.resolve(|_| Some("1:2".into())).unwrap();
        assert_eq!(c.sources["a"].url, "postgres://eu:p%40%2F1%3A2@h/db");
        let jdbc = &c.sources["b"].jdbc;
        assert_eq!((jdbc.properties["password"].as_str(), jdbc.properties["k"].as_str()), ("1:2", "v"));
        assert_eq!(jdbc.driver, ["o.jar"]);
        assert!(Config::from_toml("[sources]\na = { url = 'mysql://h', driver = 'x' }").is_err());
    }
}
