//! JSON and lists that came as text, read as PostgreSQL does with `jsonb` and arrays.

use std::collections::BTreeMap;

const DEPTH: usize = 200;

#[derive(Clone, Debug, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    /// As it is written, without an exponent.
    Number(String),
    Text(String),
    List(Vec<Json>),
    /// By size of the name, and then by name.
    Object(BTreeMap<(usize, String), Json>),
}

pub fn json(text: &str) -> Result<Json, String> {
    let mut reader = Reader { rest: text };
    reader.blank();
    let found = reader.json(0).filter(|_| reader.rest.trim_start_matches(BLANK).is_empty());
    found.ok_or_else(|| {
        let start: String = text.chars().take(40).collect();
        format!("this text isn't JSON: {start:?}")
    })
}

const BLANK: [char; 4] = [' ', '\t', '\n', '\r'];

fn hex(chars: &mut std::str::CharIndices) -> Option<u32> {
    (0..4).try_fold(0, |code, _| Some(code * 16 + chars.next()?.1.to_digit(16)?))
}

struct Reader<'a> {
    rest: &'a str,
}

impl Reader<'_> {
    fn blank(&mut self) {
        self.rest = self.rest.trim_start_matches(BLANK);
    }

    fn take(&mut self, start: &str) -> bool {
        match self.rest.strip_prefix(start) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    fn json(&mut self, depth: usize) -> Option<Json> {
        if depth > DEPTH {
            return None;
        }
        match self.rest.chars().next()? {
            '{' => {
                self.take("{");
                let mut object = BTreeMap::new();
                self.blank();
                if self.take("}") {
                    return Some(Json::Object(object));
                }
                loop {
                    self.blank();
                    let name = self.text()?;
                    self.blank();
                    if !self.take(":") {
                        return None;
                    }
                    self.blank();
                    object.insert((name.len(), name), self.json(depth + 1)?);
                    self.blank();
                    if self.take("}") {
                        return Some(Json::Object(object));
                    }
                    if !self.take(",") {
                        return None;
                    }
                }
            }
            '[' => {
                self.take("[");
                let mut list = vec![];
                self.blank();
                if self.take("]") {
                    return Some(Json::List(list));
                }
                loop {
                    self.blank();
                    list.push(self.json(depth + 1)?);
                    self.blank();
                    if self.take("]") {
                        return Some(Json::List(list));
                    }
                    if !self.take(",") {
                        return None;
                    }
                }
            }
            '"' => self.text().map(Json::Text),
            't' => self.take("true").then_some(Json::Bool(true)),
            'f' => self.take("false").then_some(Json::Bool(false)),
            'n' => self.take("null").then_some(Json::Null),
            _ => self.number(),
        }
    }

    fn text(&mut self) -> Option<String> {
        if !self.take("\"") {
            return None;
        }
        let mut out = String::new();
        let mut chars = self.rest.char_indices();
        loop {
            let (at, c) = chars.next()?;
            match c {
                '"' => {
                    self.rest = &self.rest[at + 1..];
                    return Some(out);
                }
                '\\' => {
                    let escaped = match chars.next()?.1 {
                        'u' => {
                            let first = hex(&mut chars)?;
                            let code = match first {
                                0xD800..0xDC00 => {
                                    let next = (chars.next()?.1, chars.next()?.1);
                                    let second = hex(&mut chars)?;
                                    if next != ('\\', 'u') || !(0xDC00..0xE000).contains(&second) {
                                        return None;
                                    }
                                    0x10000 + ((first - 0xD800) << 10) + (second - 0xDC00)
                                }
                                _ => first,
                            };
                            char::from_u32(code)?
                        }
                        'n' => '\n',
                        't' => '\t',
                        'r' => '\r',
                        'b' => '\u{8}',
                        'f' => '\u{c}',
                        c @ ('"' | '\\' | '/') => c,
                        _ => return None,
                    };
                    out.push(escaped);
                }
                c if c < ' ' => return None,
                c => out.push(c),
            }
        }
    }

    fn number(&mut self) -> Option<Json> {
        let end = self.rest.find(|c: char| !matches!(c, '0'..='9' | '+' | '-' | '.' | 'e' | 'E')).unwrap_or(self.rest.len());
        let (written, rest) = self.rest.split_at(end);
        let (minus, digits) = written.strip_prefix('-').map_or((false, written), |d| (true, d));
        let (mantissa, exponent) = match digits.split_once(['e', 'E']) {
            Some((m, e)) => (m, Some(e.parse::<i64>().ok()?)),
            None => (digits, None),
        };
        let (whole, part) = match mantissa.split_once('.') {
            Some((_, "")) => return None,
            Some((w, p)) => (w, p),
            None => (mantissa, ""),
        };
        let digits_only = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
        if whole.is_empty() || !digits_only(whole) || !digits_only(part) || (whole.len() > 1 && whole.starts_with('0')) {
            return None;
        }
        self.rest = rest;
        let mut text = plain(whole, part, exponent.unwrap_or(0))?;
        if minus && text.bytes().any(|b| matches!(b, b'1'..=b'9')) {
            text.insert(0, '-');
        }
        Some(Json::Number(text))
    }
}

/// Without the exponent: 1.5e3 is 1500, and 15e-3 is 0.015.
fn plain(whole: &str, part: &str, exponent: i64) -> Option<String> {
    if exponent.abs() > 20_000 {
        return None;
    }
    let mut digits = format!("{whole}{part}");
    let mut point = whole.len() as i64 + exponent;
    if point <= 0 {
        digits.insert_str(0, &"0".repeat((1 - point) as usize));
        point = 1;
    }
    let point = point as usize;
    if digits.len() < point {
        digits.push_str(&"0".repeat(point - digits.len()));
    }
    let (whole, part) = digits.split_at(point);
    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    Some(if part.is_empty() { whole.into() } else { format!("{whole}.{part}") })
}

/// The same for numbers that are equal: 1.50 is 1.5. Other texts stay.
pub fn same_number(text: &str) -> String {
    let mut reader = Reader { rest: text };
    match reader.number() {
        Some(Json::Number(n)) if reader.rest.is_empty() => {
            if n.contains('.') {
                n.trim_end_matches('0').trim_end_matches('.').into()
            } else {
                n
            }
        }
        _ => text.into(),
    }
}

impl std::fmt::Display for Json {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Json::Null => f.write_str("null"),
            Json::Bool(b) => write!(f, "{b}"),
            Json::Number(n) => f.write_str(n),
            Json::Text(t) => quoted(t, f),
            Json::List(list) => {
                f.write_str("[")?;
                for (i, item) in list.iter().enumerate() {
                    write!(f, "{}{item}", if i > 0 { ", " } else { "" })?;
                }
                f.write_str("]")
            }
            Json::Object(object) => {
                f.write_str("{")?;
                for (i, ((_, name), item)) in object.iter().enumerate() {
                    f.write_str(if i > 0 { ", " } else { "" })?;
                    quoted(name, f)?;
                    write!(f, ": {item}")?;
                }
                f.write_str("}")
            }
        }
    }
}

fn quoted(text: &str, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("\"")?;
    for c in text.chars() {
        match c {
            '"' => f.write_str("\\\""),
            '\\' => f.write_str("\\\\"),
            '\n' => f.write_str("\\n"),
            '\r' => f.write_str("\\r"),
            '\t' => f.write_str("\\t"),
            '\u{8}' => f.write_str("\\b"),
            '\u{c}' => f.write_str("\\f"),
            c if c < ' ' => write!(f, "\\u{:04x}", c as u32),
            c => write!(f, "{c}"),
        }?;
    }
    f.write_str("\"")
}

impl Json {
    pub fn field(&self, name: &str) -> Option<&Json> {
        match self {
            Json::Object(object) => object.get(&(name.len(), name.to_string())),
            _ => None,
        }
    }

    /// From 0, or from the end when negative.
    pub fn item(&self, index: i64) -> Option<&Json> {
        let list = match self {
            Json::List(list) => list.as_slice(),
            Json::Object(_) => return None,
            // For PostgreSQL, a value is also a list of one.
            value => std::slice::from_ref(value),
        };
        let index = if index < 0 { list.len() as i64 + index } else { index };
        usize::try_from(index).ok().and_then(|i| list.get(i))
    }

    pub fn path(&self, path: &[Option<String>]) -> Option<&Json> {
        path.iter().try_fold(self, |at, step| {
            let step = step.as_ref()?;
            match at {
                Json::List(_) => at.item(step.trim().parse().ok()?),
                _ => at.field(step),
            }
        })
    }

    /// Nothing for `null`.
    pub fn text(&self) -> Option<String> {
        match self {
            Json::Null => None,
            Json::Text(t) => Some(t.clone()),
            other => Some(other.to_string()),
        }
    }

    /// Whether the text is the name of a field, or one of the items.
    pub fn has(&self, name: &str) -> bool {
        match self {
            Json::Object(_) => self.field(name).is_some(),
            Json::List(list) => list.iter().any(|i| matches!(i, Json::Text(t) if t == name)),
            Json::Text(t) => t == name,
            _ => false,
        }
    }

    /// `@>`
    pub fn contains(&self, other: &Json) -> bool {
        match (self, other) {
            (Json::List(list), Json::Null | Json::Bool(_) | Json::Number(_) | Json::Text(_)) => {
                list.iter().any(|i| i.within(other))
            }
            _ => self.within(other),
        }
    }

    fn within(&self, other: &Json) -> bool {
        match (self, other) {
            (Json::Object(a), Json::Object(b)) => b.iter().all(|(name, item)| a.get(name).is_some_and(|x| x.within(item))),
            (Json::List(a), Json::List(b)) => b.iter().all(|item| a.iter().any(|x| x.within(item))),
            (Json::Number(a), Json::Number(b)) => same_number(a) == same_number(b),
            _ => self == other,
        }
    }
}

/// The items of a list, as `{1,"a b",NULL}` of PostgreSQL, `[1, "a b", null]` of JSON
/// or `[1,'a b',NULL]` of ClickHouse. A list inside of it stays as text.
pub fn list(text: &str) -> Result<Vec<Option<String>>, String> {
    items(text).ok_or_else(|| {
        let start: String = text.chars().take(40).collect();
        format!("this text isn't a list: {start:?}")
    })
}

fn items(text: &str) -> Option<Vec<Option<String>>> {
    let text = text.trim();
    let braces = text.starts_with('{');
    let inside = match braces {
        true => text.strip_prefix('{')?.strip_suffix('}')?,
        false => {
            if let Ok(Json::List(list)) = json(text) {
                return Some(list.iter().map(Json::text).collect());
            }
            text.strip_prefix('[')?.strip_suffix(']')?
        }
    };
    if inside.trim().is_empty() {
        return Some(vec![]);
    }
    let mut out = vec![];
    let mut chars = inside.chars().peekable();
    loop {
        let (mut item, mut quoted, mut depth) = (String::new(), false, 0usize);
        // The spaces after the last character that isn't one.
        let mut kept = 0;
        let mut ended = true;
        while let Some(c) = chars.next() {
            match c {
                ',' if depth == 0 => {
                    ended = false;
                    break;
                }
                '"' | '\'' if c == '"' || !braces => {
                    let whole = depth == 0;
                    quoted |= whole;
                    if !whole {
                        item.push(c);
                    }
                    loop {
                        match chars.next()? {
                            '\\' => {
                                let escaped = chars.next()?;
                                match escaped {
                                    _ if !whole => item.extend(['\\', escaped]),
                                    'n' if !braces => item.push('\n'),
                                    't' if !braces => item.push('\t'),
                                    'r' if !braces => item.push('\r'),
                                    '0' if !braces => item.push('\0'),
                                    'b' if !braces => item.push('\u{8}'),
                                    'f' if !braces => item.push('\u{c}'),
                                    c => item.push(c),
                                }
                            }
                            // ClickHouse and others may double it.
                            q if q == c && !braces && chars.peek() == Some(&c) => {
                                chars.next();
                                item.extend(std::iter::repeat_n(c, if whole { 1 } else { 2 }));
                            }
                            q if q == c => break,
                            other => item.push(other),
                        }
                    }
                    if !whole {
                        item.push(c);
                    }
                    kept = item.len();
                }
                '\\' if braces => {
                    item.push(chars.next()?);
                    quoted = true;
                    kept = item.len();
                }
                c if c.is_ascii_whitespace() => {
                    if !item.is_empty() {
                        item.push(c);
                    }
                }
                c => {
                    match c {
                        '{' | '[' | '(' => depth += 1,
                        '}' | ']' | ')' => depth = depth.checked_sub(1)?,
                        _ => {}
                    }
                    item.push(c);
                    kept = item.len();
                }
            }
        }
        if depth > 0 {
            return None;
        }
        item.truncate(kept);
        if item.is_empty() && !quoted {
            return None;
        }
        out.push((quoted || !item.eq_ignore_ascii_case("null")).then_some(item));
        if ended {
            return Some(out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_is_written_as_postgresql_does() {
        for (text, expected) in [
            (r#" {"bb":1,"a":[1.50,2e2,15E-3,-0],"b":null,"a":{"x":true}} "#, r#"{"a": {"x": true}, "b": null, "bb": 1}"#),
            (r#"[1.50,2e2,15E-3,-0,-0.10]"#, "[1.50, 200, 0.015, 0, -0.10]"),
            (r#""\u00e9\ud83d\ude00\/\n\"\u0001""#, r#""é😀/\n\"\u0001""#),
            ("[]", "[]"),
        ] {
            assert_eq!(json(text).unwrap().to_string(), expected);
        }
        for wrong in
            ["", "{", "[1,]", "01", "1.", "nul", "{1:2}", "'a'", "[1] 2", "\"\\ud800\"", "\"a", "\"\\u12", "+1", "{\"a\" 1}"]
        {
            assert!(json(wrong).is_err(), "{wrong}");
        }
        assert!(json(&"[".repeat(100_000)).is_err());
    }

    #[test]
    fn json_contains() {
        for (a, b, expected) in [
            (r#"{"a": 1.0, "b": [1, {"c": 2, "d": 3}]}"#, r#"{"a": 1, "b": [{"c": 2}]}"#, true),
            ("[1, 2]", "[2, 2, 1]", true),
            ("[1, 2]", "2", true),
            ("2", "[2]", false),
            ("[[1, 2]]", "[1]", false),
            ("[[1, 2]]", "[[1]]", true),
            ("{}", "[]", false),
            (r#"{"a": null}"#, r#"{"a": null}"#, true),
        ] {
            assert_eq!(json(a).unwrap().contains(&json(b).unwrap()), expected, "{a} {b}");
        }
    }

    #[test]
    fn lists_of_every_database() {
        let some = |items: &[&str]| items.iter().map(|i| Some(i.to_string())).collect::<Vec<_>>();
        assert_eq!(
            list(r#"{1, "a, \"b\\",x y ,{2,"}"},"NULL",""}"#).unwrap(),
            some(&["1", "a, \"b\\", "x y", "{2,\"}\"}", "NULL", ""])
        );
        assert_eq!(list(r#"[1, "a", {"b": 2}]"#).unwrap(), some(&["1", "a", "{\"b\": 2}"]));
        assert_eq!(list(r"['a\'b', 'c''d', '[']").unwrap(), some(&["a'b", "c'd", "["]));
        assert_eq!(list("{NULL,null}").unwrap(), [None, None]);
        assert_eq!(list("[NULL,1]").unwrap(), [None, Some("1".into())]);
        assert_eq!(list("{it's}").unwrap(), some(&["it's"]));
        assert_eq!(list(" { } ").unwrap(), some(&[]));
        for wrong in ["", "1", "{1", "{1,}", "{1,{2}", "{\"a}", "{1}}", "[a"] {
            assert!(list(wrong).is_err(), "{wrong}");
        }
    }
}
