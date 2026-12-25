//! What a client changes with SET. A setting that would change the meaning of a result is
//! only accepted when Trevo does what it asks.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

/// The ones that exist, with their first value.
const KNOWN: [(&str, &str); 36] = [
    ("application_name", ""),
    ("bytea_output", "hex"),
    ("client_encoding", "UTF8"),
    ("client_min_messages", "notice"),
    ("datestyle", "ISO, MDY"),
    ("default_transaction_isolation", "read committed"),
    ("default_transaction_read_only", "off"),
    ("enable_mergejoin", "on"),
    ("enable_nestloop", "on"),
    ("enable_seqscan", "on"),
    ("extra_float_digits", "1"),
    ("geqo", "on"),
    ("idle_in_transaction_session_timeout", "0"),
    ("idle_session_timeout", "0"),
    ("integer_datetimes", "on"),
    ("intervalstyle", "postgres"),
    ("is_superuser", "off"),
    ("jit", "off"),
    ("lock_timeout", "0"),
    ("max_identifier_length", "63"),
    ("max_index_keys", "32"),
    ("quote_all_identifiers", "off"),
    ("row_security", "on"),
    ("search_path", "public"),
    ("server_encoding", "UTF8"),
    ("server_version", super::SERVER_VERSION),
    ("server_version_num", super::SERVER_VERSION_NUM),
    ("standard_conforming_strings", "on"),
    ("statement_timeout", "0"),
    ("synchronize_seqscans", "on"),
    ("synchronous_commit", "on"),
    ("timezone", "UTC"),
    ("transaction_isolation", "read committed"),
    ("transaction_read_only", "off"),
    ("work_mem", "4MB"),
    ("xmloption", "content"),
];

#[derive(Debug, Default)]
struct Inner {
    set: BTreeMap<String, String>,
    /// What SET LOCAL replaced, to go back at the end of the transaction.
    before: BTreeMap<String, Option<String>>,
    /// Of the transaction that is running.
    read_only: Option<bool>,
}

#[derive(Debug, Default)]
pub struct Settings(Mutex<Inner>);

fn truth(value: &str) -> Option<bool> {
    match value.to_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Some(true),
        "off" | "false" | "no" | "0" => Some(false),
        _ => None,
    }
}

/// `5s`, `2min` or a number of milliseconds.
fn duration(value: &str) -> Option<Duration> {
    let end = value.find(|c: char| !c.is_ascii_digit()).unwrap_or(value.len());
    let number: u64 = value[..end].parse().ok()?;
    let unit = match value[end..].trim() {
        "" | "ms" => 1,
        "s" => 1000,
        "min" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    number.checked_mul(unit).map(Duration::from_millis)
}

impl Settings {
    /// Of a session that changed nothing.
    pub fn all(&self) -> Vec<(&'static str, String)> {
        KNOWN.iter().map(|(name, value)| (*name, value.to_string())).collect()
    }

    pub fn show(&self, name: &str) -> Result<String, String> {
        let name = name.to_lowercase();
        if name == "transaction_read_only" {
            return Ok(if self.read_only() { "on" } else { "off" }.into());
        }
        let set = self.0.lock().unwrap().set.get(&name).cloned();
        let known = || KNOWN.iter().find(|(n, _)| *n == name).map(|(_, v)| v.to_string());
        set.or_else(known).ok_or_else(|| format!("there is no setting {name}"))
    }

    pub fn set(&self, name: &str, value: &str, local: bool) -> Result<(), String> {
        // With a dot it is of somebody else, who may ask for it later.
        if !name.contains('.') && !KNOWN.iter().any(|(n, _)| *n == name) {
            return Err(format!("there is no setting {name}"));
        }
        let default = value.eq_ignore_ascii_case("default");
        let bare = value.trim_matches('\'').to_lowercase();
        let allowed = default
            || match name {
                "client_encoding" => matches!(bare.replace(['-', '_'], "").as_str(), "utf8" | "unicode"),
                "standard_conforming_strings" | "integer_datetimes" => truth(&bare) == Some(true),
                "bytea_output" => bare == "hex",
                "datestyle" => {
                    bare.split(',').any(|p| p.trim_matches([' ', '\'']) == "iso")
                        || !bare.contains("sql") && {
                            // Only the order of the day and the month, in dates that Trevo doesn't take anyway.
                            bare.split(',').all(|p| matches!(p.trim(), "mdy" | "dmy" | "ymd"))
                        }
                }
                "statement_timeout" => duration(&bare).is_some(),
                "default_transaction_read_only" | "transaction_read_only" => truth(&bare).is_some(),
                "server_version"
                | "server_version_num"
                | "server_encoding"
                | "is_superuser"
                | "max_identifier_length"
                | "max_index_keys" => false,
                _ => true,
            };
        if !allowed {
            return Err(format!("{name} can't be {value}"));
        }
        let mut inner = self.0.lock().unwrap();
        if name == "transaction_read_only" {
            inner.read_only = truth(&bare);
            return Ok(());
        }
        let old = match default {
            true => inner.set.remove(name),
            false => inner.set.insert(name.into(), value.into()),
        };
        if local {
            inner.before.entry(name.into()).or_insert(old);
        }
        Ok(())
    }

    pub fn reset(&self, name: Option<&str>) {
        let mut inner = self.0.lock().unwrap();
        match name {
            Some(name) => drop(inner.set.remove(name)),
            None => inner.set.clear(),
        }
    }

    pub fn begin(&self, read_only: Option<bool>) {
        if read_only.is_some() {
            self.0.lock().unwrap().read_only = read_only;
        }
    }

    pub fn end(&self) {
        let mut inner = self.0.lock().unwrap();
        inner.read_only = None;
        for (name, value) in std::mem::take(&mut inner.before) {
            match value {
                Some(value) => inner.set.insert(name, value),
                None => inner.set.remove(&name),
            };
        }
    }

    pub fn read_only(&self) -> bool {
        let inner = self.0.lock().unwrap();
        let usual = || inner.set.get("default_transaction_read_only").and_then(|v| truth(v));
        inner.read_only.or_else(usual).unwrap_or(false)
    }

    pub fn timeout(&self) -> Option<Duration> {
        let value = self.0.lock().unwrap().set.get("statement_timeout").and_then(|v| duration(v));
        value.filter(|v| !v.is_zero())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_come_and_go() {
        let s = Settings::default();
        s.set("statement_timeout", "5s", true).unwrap();
        assert_eq!(s.timeout(), Some(Duration::from_secs(5)));
        s.end();
        assert_eq!(s.timeout(), None);
        s.set("default_transaction_read_only", "on", false).unwrap();
        assert!(s.read_only());
        s.begin(Some(false));
        assert!(!s.read_only());
        s.end();
        assert_eq!(s.show("transaction_read_only").unwrap(), "on");
        s.reset(None);
        assert!(!s.read_only());
        s.set("myapp.user", "7", false).unwrap();
        assert_eq!(s.show("myapp.user").unwrap(), "7");
    }

    #[test]
    fn what_trevo_does_not_do_is_an_error() {
        let s = Settings::default();
        for (name, value) in [
            ("client_encoding", "LATIN1"),
            ("standard_conforming_strings", "off"),
            ("datestyle", "SQL, DMY"),
            ("bytea_output", "escape"),
            ("statement_timeout", "soon"),
            ("no_such", "1"),
        ] {
            assert!(s.set(name, value, false).is_err(), "{name}");
        }
        for (name, value) in [("client_encoding", "'UTF-8'"), ("datestyle", "ISO, DMY"), ("datestyle", "iso"), ("jit", "off")] {
            assert!(s.set(name, value, false).is_ok(), "{name}");
        }
    }
}
