//! Random queries, whose answer PostgreSQL knows: it has a copy of every table, in
//! a schema with the name of the source, so that the same SQL runs in both.
//!
//! TREVO_RANDOM_SEED repeats a run, and TREVO_RANDOM_QUERIES says how many.

use std::fmt::Write;

use datafusion::common::ScalarValue;

/// SplitMix64: the same numbers from the same seed, in every computer.
pub struct Dice(pub u64);

impl Dice {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    pub fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub fn of<'a, T: ?Sized>(&mut self, all: &[&'a T]) -> &'a T {
        all[self.below(all.len())]
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Int,
    Decimal,
    Float,
    Text,
    Date,
    Time,
    Zoned,
    Bool,
    Bytes,
    Clock,
}
use Kind::*;

/// The columns of every table. `gid` is a uuid where there is one, and Trevo reads it as text.
pub const COLUMNS: [(&str, Kind); 16] = [
    ("id", Int),
    ("k", Int),
    ("big", Int),
    ("amt", Decimal),
    ("dbl", Float),
    ("txt", Text),
    ("gid", Text),
    ("dt", Date),
    ("ts", Time),
    ("tz", Zoned),
    ("ok", Bool),
    ("bin", Bytes),
    ("tm", Clock),
    // An enum, a JSON and a list where there are such types, that Trevo reads as texts.
    ("en", Text),
    ("js", Text),
    ("ar", Text),
];

pub fn columns() -> String {
    COLUMNS.map(|c| c.0).join(", ")
}

/// The types of the last four columns, there and in the copy.
fn others(source: &str, copy: bool) -> [&'static str; 4] {
    let state = "enum('aberto', 'pago', 'Zé')";
    match source {
        // It has no list that is NULL.
        "ch" if copy => ["time", "text", "text", "text default '[]'"],
        _ if copy => ["time", "text", "text", "text"],
        "pg" => ["time(6)", "r_state", "jsonb", "int[]"],
        "my" | "ma" => ["time(6)", state, "json", "json"],
        "ch" => ["Nullable(String)", "Nullable(Enum8('aberto' = 1, 'pago' = 2, 'Zé' = 3))", "Nullable(String)", "Array(Int32)"],
        "ms" => ["time(6)", "nvarchar(9)", "nvarchar(40)", "nvarchar(40)"],
        "ora" => ["varchar2(20)", "varchar2(9 char)", "varchar2(40)", "varchar2(40)"],
        "d2" => ["varchar(20)", "varchar(12)", "varchar(40)", "varchar(40)"],
        _ => ["time", "text", "text", "text"],
    }
}

/// Before the tables of PostgreSQL.
pub const STATE: &str = "do $$ begin create type r_state as enum ('aberto', 'pago', 'Zé'); \
    exception when duplicate_object or unique_violation then null; end $$";

/// How a source keeps the columns.
pub struct Shape {
    pub name: &'static str,
    /// The types there, and in the copy.
    pub types: [&'static str; 12],
    pub copy: [&'static str; 12],
    pub tail: &'static str,
    /// Columns that arrive as something else, and what makes them right: # is the column.
    pub cast: &'static [(&'static str, &'static str)],
    pub writable: bool,
}

const COPY: [&str; 12] = [
    "int primary key",
    "int",
    "bigint",
    "decimal(12,3)",
    "double precision",
    "varchar(40)",
    "text",
    "date",
    "timestamp",
    "timestamptz",
    "boolean",
    "bytea",
];
const LOOSE: [&str; 12] = [
    "bigint primary key",
    "bigint",
    "bigint",
    "double precision",
    "double precision",
    "text",
    "text",
    "date",
    "timestamp",
    "timestamptz",
    "boolean",
    "bytea",
];
const FREE: [&str; 12] = [
    "int",
    "int",
    "bigint",
    "decimal(12,3)",
    "double precision",
    "text",
    "text",
    "date",
    "timestamptz",
    "timestamptz",
    "boolean",
    "bytea",
];
const EXACT: [&str; 12] =
    ["bigint", "bigint", "bigint", "numeric", "numeric", "text", "text", "date", "timestamp", "timestamptz", "boolean", "bytea"];
const TEXTS: &[(&str, &str)] = &[("dt", "cast(# as date)"), ("ts", "cast(# as timestamp)"), ("tz", "cast(# as timestamptz)")];
const MYSQL: [&str; 12] = [
    "int primary key",
    "int",
    "bigint",
    "decimal(12,3)",
    "double",
    "varchar(40)",
    "char(36)",
    "date",
    "datetime(6)",
    "timestamp(6) null",
    "bit(1)",
    "varbinary(20)",
];

pub const SHAPES: [Shape; 7] = [
    Shape {
        name: "pg",
        types: [
            "int primary key",
            "int",
            "bigint",
            "decimal(12,3)",
            "double precision",
            "varchar(40)",
            "uuid",
            "date",
            "timestamp",
            "timestamptz",
            "boolean",
            "bytea",
        ],
        copy: COPY,
        tail: "",
        cast: &[],
        writable: true,
    },
    Shape { name: "my", types: MYSQL, copy: COPY, tail: "", cast: &[], writable: true },
    Shape { name: "ma", types: MYSQL, copy: COPY, tail: "", cast: &[], writable: true },
    Shape {
        name: "ch",
        types: [
            "Int32",
            "Nullable(Int32)",
            "Nullable(Int64)",
            "Nullable(Decimal(12,3))",
            "Nullable(Float64)",
            "Nullable(String)",
            "Nullable(UUID)",
            "Nullable(Date32)",
            "Nullable(DateTime64(6, 'UTC'))",
            "Nullable(DateTime64(6, 'America/Sao_Paulo'))",
            "Nullable(Bool)",
            "Nullable(String)",
        ],
        copy: FREE,
        tail: " engine = MergeTree order by id",
        cast: &[("bin", "cast(# as bytea)")],
        writable: true,
    },
    Shape {
        name: "lt",
        types: [
            "integer primary key",
            "integer",
            "bigint",
            "decimal(12,3)",
            "double",
            "varchar(40)",
            "text",
            "date",
            "timestamp",
            "text",
            "boolean",
            "blob",
        ],
        copy: LOOSE,
        tail: "",
        cast: TEXTS,
        writable: true,
    },
    // Loaded by `tests/random.rs`: a file and a collection.
    Shape {
        name: "cs",
        types: EXACT,
        copy: EXACT,
        tail: "",
        cast: &[("tz", "cast(# as timestamptz)"), ("bin", "cast(# as bytea)")],
        writable: false,
    },
    Shape { name: "mg", types: EXACT, copy: LOOSE, tail: "", cast: TEXTS, writable: false },
];

/// The databases of dev/servers.yml, that only JDBC reaches.
pub const SERVERS: [Shape; 4] = [
    Shape {
        name: "ora",
        types: [
            "number(9) primary key",
            "number(9)",
            "number(19)",
            "number(12,3)",
            "binary_double",
            "varchar2(40 char)",
            "varchar2(36)",
            "date",
            "timestamp(6)",
            "timestamp(6) with time zone",
            "number(1)",
            "raw(20)",
        ],
        copy: [
            "int primary key",
            "int",
            "bigint",
            "decimal(12,3)",
            "double precision",
            "varchar(40)",
            "text",
            "date",
            "timestamp",
            "timestamptz",
            "boolean",
            "bytea",
        ],
        tail: "",
        cast: &[("dt", "cast(# as date)"), ("ok", "(#/*::int*/ <> 0)")],
        writable: true,
    },
    Shape {
        name: "ms",
        types: [
            "int primary key",
            "int",
            "bigint",
            "decimal(12,3)",
            "float",
            "nvarchar(40)",
            "uniqueidentifier",
            "date",
            "datetime2(6)",
            "datetimeoffset(6)",
            "bit",
            "varbinary(20)",
        ],
        copy: COPY,
        tail: "",
        cast: &[],
        writable: true,
    },
    Shape {
        name: "d2",
        types: [
            "int not null primary key",
            "int",
            "bigint",
            "decimal(12,3)",
            "double",
            "varchar(40)",
            "char(36)",
            "date",
            "timestamp(6)",
            "timestamp(6)",
            "boolean",
            "varbinary(20)",
        ],
        copy: COPY,
        tail: "",
        cast: &[("tz", "cast(# as timestamptz)")],
        writable: true,
    },
    // Created by dev/fixtures/sybase.sql.
    Shape {
        name: "sy",
        types: EXACT,
        copy: [
            "int primary key",
            "int",
            "bigint",
            "decimal(12,3)",
            "double precision",
            "varchar(40)",
            "text",
            "date",
            "timestamp",
            "timestamptz",
            "boolean",
            "bytea",
        ],
        tail: "",
        cast: &[("tz", "cast(# as timestamptz)"), ("ok", "(#/*::int*/ <> 0)")],
        writable: false,
    },
];

impl Shape {
    pub fn column(&self, alias: &str, name: &str) -> String {
        // In MySQL it goes to 838 hours, so it is a text for Trevo.
        if name == "tm" && matches!(self.name, "ch" | "lt" | "cs" | "mg" | "ora" | "d2" | "my" | "ma") {
            return format!("cast({alias}.tm as time)");
        }
        match self.cast.iter().find(|c| c.0 == name) {
            Some((_, made)) => made.replace('#', &format!("{alias}.{name}")),
            None => format!("{alias}.{name}"),
        }
    }

    pub fn create(&self, table: &str, copy: bool) -> String {
        let types = if copy { &self.copy } else { &self.types };
        let list: Vec<String> = COLUMNS
            .iter()
            .zip(types.iter().chain(&others(self.name, copy)))
            .map(|((name, _), ty)| format!("{name} {ty}"))
            .collect();
        format!("create table {table} ({}){}", list.join(", "), if copy { "" } else { self.tail })
    }
}

/// A constant, that goes in the SQL or as a parameter of it.
#[derive(Clone)]
pub struct Constant {
    pub sql: String,
    pub value: ScalarValue,
}

/// The value of a cell in the syntax of PostgreSQL, or `None` for NULL.
pub type Cell = Option<String>;

const WORDS: [&str; 26] = [
    "a", "A", "a ", " a", "b", "É", "é", "e", "100%", "a_b", "10", "007", "7", "ss", "ß", "日本", "Acao", "Ação", "d'água",
    "x\\y", "zz", "", "null", "\"q\"", "a,b", "😀",
];
const DATES: [&str; 7] = ["2024-02-29", "1970-01-01", "1969-12-31", "2025-01-01", "2019-02-17", "1900-01-01", "2024-02-28"];
const TIMES: [&str; 7] = [
    "2024-02-29 12:00:00.000001",
    "2024-02-29 12:00:00",
    "1970-01-01 00:00:00",
    "2019-02-17 00:30:00",
    "2025-01-01 02:59:59.999999",
    "2024-02-29 00:00:00",
    "2018-11-04 03:00:00",
];
/// Without the first of 1970, that a timestamp of MySQL can't keep.
const INSTANTS: [&str; 4] = ["2024-02-29 12:00:00.000001", "2024-02-29 02:59:59.5", "2019-02-17 00:30:00", "2018-11-04 03:00:00"];
const DECIMALS: [&str; 10] = ["10.5", "1.005", "0.001", "2.675", "100", "-0.001", "999999999.999", "-999999999.999", "0", "7"];
const FLOATS: [&str; 8] = ["0.1", "2.5", "3", "-1.5", "0", "1e15", "0.30000000000000004", "7"];
const BIGS: [&str; 8] = ["9223372036854775807", "-9223372036854775808", "9007199254740993", "4294967296", "1", "2", "3", "7"];
const UUIDS: [&str; 3] =
    ["0b8a3f0e-1111-4222-8333-444455556666", "0b8a3f0e-1111-4222-8333-444455556667", "ffffffff-1111-4222-8333-444455556666"];
const CLOCKS: [&str; 6] = ["00:00:00", "23:59:59.999999", "12:00:00", "12:00:00.5", "00:30:00", "13:14:15.123456"];
const STATES: [&str; 3] = ["aberto", "pago", "Zé"];
const JSONS: [&str; 9] = [
    "{\"a\": 1}",
    "[1, 2]",
    "null",
    "{}",
    "\"x\"",
    "{\"a\": {\"b\": [1, null]}, \"c\": \"x\"}",
    "[\"a\", 2.5, {\"a\": 1}]",
    "{\"a\": null, \"b\": true}",
    "[[1, 2], []]",
];
const LISTS: [&str; 5] = ["1, 2", "", "7", "-1, 0, 1", "2, 2, 1"];
const BYTES: [&str; 4] = ["00ff", "61", "", "5c27"];

/// The rows of a small table, full of what the databases disagree about.
pub fn small(dice: &mut Dice, count: usize) -> Vec<Vec<Cell>> {
    (1..=count)
        .map(|id| {
            let row = COLUMNS.map(|(name, kind)| {
                if name == "id" {
                    return Some(id.to_string());
                }
                if dice.chance(18) {
                    return None;
                }
                Some(match (name, kind) {
                    ("big", _) => dice.of(&BIGS).to_string(),
                    ("gid", _) => dice.of(&UUIDS).to_string(),
                    ("en", _) => dice.of(&STATES).to_string(),
                    ("js", _) => dice.of(&JSONS).to_string(),
                    ("ar", _) => format!("[{}]", dice.of(&LISTS)),
                    (_, Clock) => dice.of(&CLOCKS).to_string(),
                    (_, Int) => dice.below(8).to_string(),
                    (_, Decimal) => dice.of(&DECIMALS).to_string(),
                    (_, Float) => dice.of(&FLOATS).to_string(),
                    (_, Text) => dice.of(&WORDS).to_string(),
                    (_, Date) => dice.of(&DATES).to_string(),
                    (_, Time) => dice.of(&TIMES).to_string(),
                    (_, Zoned) => format!("{}+00", dice.of(&INSTANTS)),
                    (_, Bool) => dice.chance(50).to_string(),
                    (_, Bytes) => dice.of(&BYTES).to_string(),
                })
            });
            row.to_vec()
        })
        .collect()
}

/// The rows of a table that doesn't fit in a list of keys, nor in a small memory.
pub fn large(count: usize, step: usize) -> Vec<Vec<Cell>> {
    (1..=count)
        .map(|id| {
            let other = id * step % count;
            let some = |n: usize, text: String| (id % n != 0).then_some(text);
            vec![
                Some(id.to_string()),
                some(11, (id % 97).to_string()),
                some(13, other.to_string()),
                some(17, format!("{}.{:03}", other % 1000, id % 8 * 125)),
                some(19, format!("{}", (id % 640) as f64 / 8.0)),
                some(23, format!("{} {}", WORDS[id % WORDS.len()], other)),
                Some(format!("00000000-0000-4000-8000-{other:012}")),
                some(29, DATES[id % DATES.len()].into()),
                some(31, format!("2024-01-{:02} {:02}:{:02}:00", id % 28 + 1, id % 24, other % 60)),
                some(37, format!("2024-01-{:02} {:02}:30:00+00", id % 28 + 1, other % 24)),
                Some((id % 3 == 0).to_string()),
                some(41, format!("{:08x}", id)),
                some(43, format!("{:02}:{:02}:00", id % 24, other % 60)),
                some(47, STATES[id % 3].into()),
                some(53, format!("{{\"a\": {}}}", other % 50)),
                some(59, format!("[{}, 1]", id % 40)),
            ]
        })
        .collect()
}

/// What a source can't keep, both there and in the copy.
pub fn kept(source: &str, mut rows: Vec<Vec<Cell>>) -> Vec<Vec<Cell>> {
    for (cell, (name, _)) in rows.iter_mut().flat_map(|r| r.iter_mut().zip(COLUMNS)) {
        if name == "ar" {
            // As each one writes a list.
            match source {
                "ch" => *cell = Some(cell.as_deref().unwrap_or("[]").replace(' ', "")),
                "pg" => *cell = cell.as_deref().map(|t| t.replace(' ', "").replace('[', "{").replace(']', "}")),
                _ => {}
            }
            continue;
        }
        let Some(text) = cell.as_deref() else { continue };
        let binary = name == "bin" && !matches!(text, "" | "61" | "5c27");
        // Their texts are the only binary they have. An empty cell of a CSV file is NULL.
        if (matches!(source, "ch" | "cs") && binary) || (source == "cs" && matches!(text, "" | "null")) {
            *cell = None;
        } else if source == "ora" && text.is_empty() {
            // It has no empty text.
            *cell = None;
        } else if source == "sy" {
            // Its texts are ASCII, and lose the spaces at the end.
            let text = text.trim_end().to_string();
            *cell = Some(text).filter(|t| !t.is_empty() && t.is_ascii());
        }
    }
    rows
}

/// A value in the SQL of a database.
fn written(source: &str, name: &str, kind: Kind, cell: &Cell) -> String {
    let Some(text) = cell else { return "null".into() };
    if source == "ch" && name == "ar" {
        return text.clone();
    }
    let slash = matches!(source, "my" | "ma" | "ch");
    let quoted = |t: &str| format!("'{}'", if slash { t.replace('\\', "\\\\") } else { t.into() }.replace('\'', "''"));
    match kind {
        Int | Decimal | Float => text.clone(),
        Bool if source == "ch" || source == "copy" || source == "pg" || source == "d2" => text.clone(),
        Bool => if text == "true" { "1" } else { "0" }.into(),
        Bytes => match source {
            "pg" | "copy" => format!("'\\x{text}'"),
            "ch" => format!("unhex('{text}')"),
            "ora" => format!("hextoraw('{text}')"),
            "ms" | "sy" => format!("0x{text}"),
            "d2" => format!("varbinary(x'{text}')"),
            _ => format!("x'{text}'"),
        },
        Zoned if source == "ch" => format!("toDateTime64('{}', 6, 'UTC')", text.trim_end_matches("+00")),
        Date if source == "ora" => format!("date '{text}'"),
        Time if source == "ora" => format!("timestamp '{text}'"),
        Zoned if source == "ora" => format!("timestamp '{}:00'", text.replace('+', " +")),
        Zoned if source == "ms" => format!("'{}:00'", text.replace('+', " +")),
        Zoned if source == "d2" || source == "sy" => quoted(text.trim_end_matches("+00")),
        Text if source == "ms" => format!("N{}", quoted(text)),
        Zoned if source == "my" || source == "ma" => quoted(text.trim_end_matches("+00")),
        _ => quoted(text),
    }
}

/// INSERT statements that a database takes in one go.
pub fn inserts(source: &str, table: &str, rows: &[Vec<Cell>]) -> Vec<String> {
    let line = |row: &Vec<Cell>| {
        let cells: Vec<String> = COLUMNS.iter().zip(row).map(|((name, kind), cell)| written(source, name, *kind, cell)).collect();
        format!("({})", cells.join(","))
    };
    let chunk = |rows: &[Vec<Cell>]| {
        format!("insert into {table} ({}) values {}", columns(), rows.iter().map(line).collect::<Vec<_>>().join(","))
    };
    let most = match source {
        "ora" | "sy" => 1,
        "d2" | "ms" => 200,
        _ => 1000,
    };
    rows.chunks(most).map(chunk).collect()
}

/// A query with its constants apart.
#[derive(Clone)]
pub struct Query {
    sql: String,
    constants: Vec<Constant>,
    /// The order of the rows is known.
    pub ordered: bool,
}

const MARK: char = '\u{1}';

impl Query {
    pub fn plain(sql: &str) -> Query {
        Query { sql: sql.into(), constants: vec![], ordered: false }
    }

    fn fill(&self, with: impl Fn(usize) -> String) -> String {
        let mut out = String::new();
        for (i, part) in self.sql.split(MARK).enumerate() {
            match i % 2 {
                0 => out += part,
                _ => out += &with(part.parse().unwrap()),
            }
        }
        out
    }

    pub fn gives_rows(&self) -> bool {
        self.sql.contains(" returning ")
    }

    pub fn text(&self) -> String {
        self.fill(|i| self.constants[i].sql.clone())
    }

    /// PostgreSQL doesn't compare a text with a number by itself, and Trevo does.
    pub fn for_judge(&self) -> String {
        self.text().replace("/*", "").replace("*/", "")
    }

    pub fn with_parameters(&self) -> (String, Vec<ScalarValue>) {
        let used: std::cell::RefCell<Vec<usize>> = Default::default();
        let sql = self.fill(|i| {
            let mut used = used.borrow_mut();
            let at = used.iter().position(|u| *u == i).unwrap_or_else(|| {
                used.push(i);
                used.len() - 1
            });
            format!("${}", at + 1)
        });
        (sql, used.into_inner().into_iter().map(|i| self.constants[i].value.clone()).collect())
    }
}

#[derive(Clone)]
struct Alias {
    name: String,
    /// Which of the shapes, when the columns still need its casts.
    raw: Option<usize>,
}

/// The name of a subquery: one like that of the query outside would hide its columns.
fn inside(from: &[Alias]) -> String {
    let mut name = "s".to_string();
    while from.iter().any(|a| a.name == name) {
        name.push('s');
    }
    name
}

/// Writes queries over some of the shapes.
pub struct Writer<'a> {
    pub dice: Dice,
    pub shapes: Vec<&'a Shape>,
    pub tables: &'static [&'static str],
    constants: Vec<Constant>,
    /// Oracle has no empty text, so none is written there.
    pub no_empty: bool,
}

impl<'a> Writer<'a> {
    pub fn new(seed: u64, shapes: Vec<&'a Shape>, tables: &'static [&'static str]) -> Self {
        Self { dice: Dice(seed), shapes, tables, constants: vec![], no_empty: false }
    }

    fn finish(&mut self, sql: String, ordered: bool) -> Query {
        Query { sql, constants: std::mem::take(&mut self.constants), ordered }
    }

    fn constant(&mut self, kind: Kind) -> String {
        let d = &mut self.dice;
        let text = |t: &str| format!("'{}'", t.replace('\'', "''"));
        let micros = |t: &str| {
            let ScalarValue::TimestampMicrosecond(v, _) = ScalarValue::Utf8(Some(t.replace(' ', "T")))
                .cast_to(&datafusion::arrow::datatypes::DataType::Timestamp(
                    datafusion::arrow::datatypes::TimeUnit::Microsecond,
                    None,
                ))
                .unwrap()
            else {
                unreachable!()
            };
            v
        };
        let (sql, value) = match kind {
            Int => {
                let v = d.of(&["0", "1", "2", "3", "5", "-1", "7", "42"]).to_string();
                let n = v.parse().ok();
                (v, ScalarValue::Int64(n))
            }
            Decimal => {
                let v = d.of(&DECIMALS).to_string();
                let scale = v.split_once('.').map_or(0, |p| p.1.len());
                let digits = v.bytes().filter(u8::is_ascii_digit).count() as u8;
                let n = v.replace('.', "").parse().ok();
                (v, ScalarValue::Decimal128(n, digits, scale as i8))
            }
            Float => {
                let v = d.of(&FLOATS[..5]).to_string();
                let n = v.parse().ok();
                (v, ScalarValue::Float64(n))
            }
            Text => {
                let v = d.of(if self.no_empty { &WORDS[..21] } else { &WORDS }).to_string();
                (text(&v), ScalarValue::Utf8(Some(v)))
            }
            Date => {
                let v = d.of(&DATES);
                let days = ScalarValue::Utf8(Some(v.into())).cast_to(&datafusion::arrow::datatypes::DataType::Date32).unwrap();
                (format!("date '{v}'"), days)
            }
            Time => {
                let v = d.of(&TIMES);
                (format!("timestamp '{v}'"), ScalarValue::TimestampMicrosecond(micros(v), None))
            }
            Zoned => {
                let v = d.of(&INSTANTS);
                (format!("timestamptz '{v}+00'"), ScalarValue::TimestampMicrosecond(micros(v), Some("UTC".into())))
            }
            Bool => {
                let v = d.chance(50);
                (v.to_string(), ScalarValue::Boolean(Some(v)))
            }
            Clock => {
                let v = d.of(&CLOCKS);
                let value = ScalarValue::Utf8(Some(v.into()));
                let ty = datafusion::arrow::datatypes::DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond);
                (format!("time '{v}'"), value.cast_to(&ty).unwrap())
            }
            Bytes => {
                let v = d.of(&["a", "", "zz"]);
                (format!("cast('{v}' as bytea)"), ScalarValue::Binary(Some(v.into())))
            }
        };
        self.constants.push(Constant { sql, value });
        format!("{MARK}{}{MARK}", self.constants.len() - 1)
    }

    fn named(&self, alias: &Alias, column: &str) -> String {
        match alias.raw {
            Some(shape) => self.shapes[shape].column(&alias.name, column),
            None => format!("{}.{column}", alias.name),
        }
    }

    fn column(&mut self, from: &[Alias], kind: Kind) -> String {
        let alias = &from[self.dice.below(from.len())];
        let names: Vec<&str> = COLUMNS.iter().filter(|c| c.1 == kind).map(|c| c.0).collect();
        let name = self.dice.of(&names);
        self.named(alias, name)
    }

    fn any(&mut self, from: &[Alias]) -> (String, Kind) {
        let kind = COLUMNS[self.dice.below(COLUMNS.len())].1;
        (self.column(from, kind), kind)
    }

    /// Texts here, and `jsonb` and arrays for the judge.
    fn json(&mut self, from: &[Alias]) -> String {
        let alias = &from[self.dice.below(from.len())];
        format!("{}/*::jsonb*/", self.named(alias, "js"))
    }

    fn list(&mut self, from: &[Alias]) -> String {
        let alias = &from[self.dice.below(from.len())];
        format!("/*translate(*/{}/*, '[]', '{{}}')::int[]*/", self.named(alias, "ar"))
    }

    fn nested(&mut self, from: &[Alias]) -> String {
        let (op, all) = (self.dice.of(&["=", "<>", "<", ">="]), self.dice.of(&["any", "all"]));
        match self.dice.below(8) {
            0 => {
                let other = self.dice.of(&["{\"a\": 1}", "[1]", "{}", "{\"a\": {}}", "1", "[[2]]", "\"x\"", "{\"a\": null}"]);
                format!("{} @> '{other}'/*::jsonb*/", self.json(from))
            }
            1 => format!("{} <@ {}", self.json(from), self.json(from)),
            2 => format!("{} ? '{}'", self.json(from), self.dice.of(&["a", "x", "b", "1"])),
            3 => format!("{} {} array['a', 'b']", self.json(from), self.dice.of(&["?|", "?&"])),
            4 => format!("{} {} {}", self.list(from), self.dice.of(&["@>", "<@", "&&"]), self.list(from)),
            5 => format!("{} {} '{{1,2}}'", self.list(from), self.dice.of(&["@>", "<@", "&&"])),
            6 => format!("{} {op} {all}({})", self.column(from, Int), self.list(from)),
            _ => format!("{} {op} {all}({})", self.column(from, Decimal), self.list(from)),
        }
    }

    fn id(&mut self, from: &[Alias]) -> String {
        format!("{}.id", from[self.dice.below(from.len())].name)
    }

    fn expression(&mut self, from: &[Alias], kind: Kind, depth: usize) -> String {
        if depth == 0 || self.dice.chance(45) {
            return if self.dice.chance(80) { self.column(from, kind) } else { self.constant(kind) };
        }
        if self.dice.chance(30) {
            let (a, b) = (self.expression(from, kind, depth - 1), self.expression(from, kind, depth - 1));
            // With only constants, PostgreSQL would have to guess the type.
            let c = self.column(from, kind);
            return match self.dice.below(3) {
                0 => format!("coalesce({a}, {c})"),
                1 => format!("nullif({c}, {b})"),
                _ => {
                    let when = self.condition(from, 0);
                    format!("(case when {when} then {c} else {b} end)")
                }
            };
        }
        if self.dice.chance(8) {
            return self.scalar(from, kind);
        }
        if kind == Text && self.dice.chance(20) {
            let js = self.json(from);
            return match self.dice.below(5) {
                0 => format!("({js} ->> '{}')", self.dice.of(&["a", "b", "z"])),
                1 => format!("({js} -> 'a')/*::text*/"),
                2 => format!("({js} -> {})/*::text*/", self.dice.of(&["0", "1", "-1"])),
                3 => format!("({js} -> 'a' ->> 'b')"),
                _ => format!("({js} #>> '{}')", self.dice.of(&["{a,b}", "{a,b,0}", "{0,0}", "{2,a}", "{}"])),
            };
        }
        if kind == Int && self.dice.chance(12) {
            let ar = self.list(from);
            return match self.dice.below(3) {
                0 => format!("cardinality({ar})"),
                1 => format!("array_length({ar}, 1)"),
                // It is a text here.
                _ => format!("cast(({ar})[{}] as int)", 1 + self.dice.below(3)),
            };
        }
        let id = self.id(from);
        let e = self.expression(from, kind, depth - 1);
        match kind {
            Int => match self.dice.below(10) {
                7 => {
                    let part =
                        self.dice.of(&["year", "month", "day", "hour", "minute", "dow", "doy", "week", "quarter", "epoch"]);
                    format!("cast(floor(extract({part} from {})) as bigint)", self.column(from, Time))
                }
                8 => format!("({} - {})", self.column(from, Date), self.column(from, Date)),
                9 => format!("strpos({e_text}, 'a')", e_text = self.column(from, Text)),
                0 => format!("({id} {} {})", self.dice.of(&["+", "-", "*"]), self.id(from)),
                1 => format!("abs({id})"),
                2 => format!("({id} % 3)"),
                // Every number of Oracle is a decimal.
                3 if self.shapes.iter().any(|s| s.name == "ora") => format!("(cast({id} as int) / 2)"),
                3 => format!("({id} / 2)"),
                4 => format!("cast({id} * 2 as int)"),
                5 => {
                    let part = self.dice.of(&["year", "month", "day", "quarter"]);
                    format!("cast(date_part('{part}', {}) as int)", self.column(from, Date))
                }
                _ => format!("length({})", self.expression(from, Text, depth - 1)),
            },
            Decimal => match self.dice.below(5) {
                0 => format!("({} {} {id})", self.column(from, Decimal), self.dice.of(&["+", "-", "*"])),
                1 => format!("abs({e})"),
                2 => format!("round(cast({e} as decimal(20,6)), 1)"),
                3 => format!("cast({id} as decimal(12,3))"),
                _ => format!("({} + {})", self.column(from, Decimal), self.column(from, Decimal)),
            },
            Float => match self.dice.below(3) {
                0 => format!("({e} {} {})", self.dice.of(&["+", "-", "*"]), self.column(from, Float)),
                1 => format!("abs({e})"),
                _ => format!("cast({id} as double precision)"),
            },
            Text => match self.dice.below(12) {
                9 => format!("regexp_replace({e}, '{}', 'x')", self.dice.of(&["a+", "[0-9]", "^.", "(a|b)$", "\\\\"])),
                10 => format!("regexp_replace({e}, '{}', '-', 'g')", self.dice.of(&["a|b", "[0-9]+", "."])),
                11 => format!("({e} || {})", self.column(from, Text)),
                0 => format!("ltrim({e})"),
                1 => format!("rtrim({e})"),
                2 => format!("trim({e})"),
                3 => format!("substring({e}, 1, 2)"),
                4 => format!("replace({e}, 'a', 'x')"),
                5 if !self.no_empty => format!("concat({e}, {})", self.column(from, Text)),
                // The judge has an uppercase for ß that no other has.
                6 => format!("upper(replace({e}, 'ß', 'b'))"),
                7 => format!("lower({e})"),
                _ => format!("cast({id} as varchar)"),
            },
            Date => match self.dice.below(2) {
                0 => format!("cast({} as date)", self.column(from, Time)),
                _ => format!("cast(cast({} as varchar) as date)", self.column(from, Date)),
            },
            Time => match self.dice.below(5) {
                3 => {
                    let step = self.dice.of(&["1 day", "3 months", "1 year", "90 minutes", "1 month 2 days", "36 hours"]);
                    format!("({} {} interval '{step}')", self.column(from, Time), self.dice.of(&["+", "-"]))
                }
                4 => {
                    let step = self.dice.of(&["1 day", "1 month", "12 hours"]);
                    // Of whole days, Trevo makes a date and PostgreSQL its midnight.
                    format!("cast({} {} interval '{step}' as timestamp)", self.column(from, Date), self.dice.of(&["+", "-"]))
                }
                0 => format!("cast({} as timestamp)", self.column(from, Date)),
                1 => format!("date_trunc('{}', {})", self.dice.of(&["hour", "day", "month"]), self.column(from, Time)),
                _ => format!("cast({} as timestamp)", self.column(from, Zoned)),
            },
            Bool => format!("({})", self.condition(from, 0)),
            Clock => format!("cast({} as time)", self.column(from, Time)),
            Zoned | Bytes => self.column(from, kind),
        }
    }

    /// A subquery that gives one value.
    fn scalar(&mut self, from: &[Alias], kind: Kind) -> String {
        let n = inside(from);
        let (table, s) = self.table(&n);
        let c = self.column(std::slice::from_ref(&s), kind);
        // One value of each row outside, which has at most one here.
        if self.dice.chance(25) {
            let list = if self.dice.chance(20) { "distinct " } else { "" };
            return format!("(select {list}{c} from {table} {n} where {n}.id = {})", self.id(from));
        }
        let small = !self.tables.contains(&"r_l");
        if small && self.dice.chance(20) {
            let (op, down) = (self.dice.of(&["<=", "<", ">=", "<>"]), self.dice.of(&["", " desc"]));
            return format!("(select {c} from {table} {n} where {n}.id {op} {} order by {n}.id{down} limit 1)", self.id(from));
        }
        let only = match self.dice.below(if small { 4 } else { 3 }) {
            0 => String::new(),
            1 => format!(" where {}", self.condition(std::slice::from_ref(&s), 0)),
            2 => format!(" where {n}.{} = {}", self.dice.of(&["k", "id"]), self.id(from)),
            _ => format!(" where {n}.id {} {}", self.dice.of(&["<", "<=", ">", "<>"]), self.id(from)),
        };
        match kind {
            Int if self.dice.chance(50) => format!("(select count(*) from {table} {n}{only})"),
            // These have no maximum.
            Bool | Bytes => format!("(select {c} from {table} {n} where {n}.id = {})", 1 + self.dice.below(15)),
            _ => format!("(select {}({c}) from {table} {n}{only})", self.dice.of(&["min", "max"])),
        }
    }

    fn condition(&mut self, from: &[Alias], depth: usize) -> String {
        if depth > 0 && self.dice.chance(50) {
            let (a, b) = (self.condition(from, depth - 1), self.condition(from, depth - 1));
            return match self.dice.below(3) {
                0 => format!("({a} and {b})"),
                1 => format!("({a} or {b})"),
                _ => format!("not ({a})"),
            };
        }
        if self.dice.chance(8) {
            return format!("({})", self.nested(from));
        }
        let kinds = [Int, Int, Decimal, Float, Text, Text, Date, Time, Zoned, Bool, Bytes, Clock];
        let kind = kinds[self.dice.below(kinds.len())];
        let c = self.column(from, kind);
        let not = self.dice.of(&["", "not "]);
        match self.dice.below(15) {
            12 => format!("{c} is {not}distinct from {}", self.column(from, kind)),
            13 => {
                let op = self.dice.of(&["~", "~*", "!~", "!~*"]);
                format!("{} {op} '{}'", self.column(from, Text), self.dice.of(&["a", "^A", "[0-9]+$", "^.$", "é", "a.b", "^$"]))
            }
            14 => format!("{} {not}ilike '{}'", self.column(from, Text), self.dice.of(&["a%", "%É%", "ACAO", "_", "%\\\\%"])),
            0 | 1 => {
                let op = self.dice.of(&["=", "<>", "<", "<=", ">", ">="]);
                format!("{c} {op} {}", self.constant(kind))
            }
            2 => {
                let op = self.dice.of(&["=", "<>", "<", ">"]);
                format!("{c} {op} {}", self.column(from, kind))
            }
            3 => format!("{c} is {not}null"),
            4 | 5 => format!("{c} {not}in ({}, {})", self.constant(kind), self.constant(kind)),
            6 => format!("{c} {not}between {} and {}", self.constant(kind), self.constant(kind)),
            7 => {
                let pattern = self.dice.of(&["a%", "%a", "%a%", "A%", "_", "%_%", "é%", "%\\%", "10_\\%", "%"]);
                format!("{} {not}like '{pattern}'", self.column(from, Text))
            }
            8 => {
                let op = self.dice.of(&["=", "<", ">"]);
                format!("{} {op} {}", self.expression(from, kind, 1), self.constant(kind))
            }
            // Numbers of different kinds, and a number with a text.
            9 => {
                let op = self.dice.of(&["=", "<>", "<", ">="]);
                let numbers = [Int, Decimal, Float];
                let (a, b) = (numbers[self.dice.below(3)], numbers[self.dice.below(3)]);
                match self.dice.below(6) {
                    0 => format!("cast({} as varchar) = {}", self.column(from, Int), self.column(from, Text)),
                    1 => format!("concat('00', cast({} as varchar))/*::bigint*/ {op} {}", self.id(from), self.column(from, a)),
                    2 => format!("{} {op} {}", self.column(from, Time), self.column(from, Zoned)),
                    3 => format!("{} {op} {}", self.column(from, Date), self.column(from, Time)),
                    _ => format!("{} {op} {}", self.column(from, a), self.column(from, b)),
                }
            }
            _ => self.subquery(from, kind),
        }
    }

    fn subquery(&mut self, from: &[Alias], kind: Kind) -> String {
        let n = inside(from);
        let (table, s) = self.table(&n);
        let s = [s];
        let c = self.column(&s, kind);
        let outer = self.column(from, kind);
        let mut only = String::new();
        if self.dice.chance(40) {
            let (a, b) = (self.dice.of(&["k", "id"]), self.dice.of(&["k", "id"]));
            let alias = &from[self.dice.below(from.len())].name;
            only = format!(" where {n}.{a} {} {alias}.{b}", self.dice.of(&["=", "<", ">"]));
        } else if self.dice.chance(50) {
            only = format!(" where {c} is not null");
        }
        let not = self.dice.of(&["", "not "]);
        if self.dice.chance(25) {
            let op = self.dice.of(&["=", "<>", "<", ">=", ">"]);
            return format!("{outer} {op} {} (select {c} from {table} {n}{only})", self.dice.of(&["any", "all"]));
        }
        match self.dice.chance(50) {
            true => format!("{outer} {not}in (select {c} from {table} {n}{only})"),
            false => format!("{not}exists (select 1 from {table} {n} where {c} = {outer})"),
        }
    }

    fn table_of(&mut self, shape: usize, alias: &str) -> (String, Alias) {
        let name = format!("{}.{}", self.shapes[shape].name, self.dice.of(self.tables));
        let raw = Alias { name: alias.into(), raw: Some(shape) };
        if self.dice.chance(75) {
            return (name, raw);
        }
        let q = Alias { name: "q".into(), raw: Some(shape) };
        let list = COLUMNS.map(|(c, _)| format!("{} as {c}", self.named(&q, c))).join(", ");
        let only = if self.dice.chance(60) { format!(" where {}", self.condition(&[q], 0)) } else { String::new() };
        (format!("(select {list} from {name} q{only})"), Alias { name: alias.into(), raw: None })
    }

    fn table(&mut self, alias: &str) -> (String, Alias) {
        let shape = self.dice.below(self.shapes.len());
        self.table_of(shape, alias)
    }

    fn from(&mut self) -> (String, Vec<Alias>) {
        let count = [1, 2, 2, 2, 3, 3, 4][self.dice.below(7)];
        let mut order: Vec<usize> = (0..self.shapes.len()).collect();
        for i in (1..order.len()).rev() {
            order.swap(i, self.dice.below(i + 1));
        }
        let (mut sql, mut all) = (String::new(), vec![]);
        for i in 0..count {
            let name = ["x", "y", "z", "v"][i];
            let (table, alias) = self.table_of(order[i % order.len()], name);
            if i == 0 {
                sql = format!("{table} {name}");
            } else {
                let kinds = [Int, Int, Int, Decimal, Float, Text, Date, Time, Zoned, Bytes, Clock];
                let kind = kinds[self.dice.below(kinds.len())];
                let join = self.dice.of(&["inner", "inner", "left", "left", "right", "full"]);
                let other = match kind {
                    Decimal if self.dice.chance(40) => Float,
                    Int if self.dice.chance(15) => Decimal,
                    Time if self.dice.chance(40) => Zoned,
                    kind => kind,
                };
                let (a, b) = (self.column(&all, kind), self.column(std::slice::from_ref(&alias), other));
                let mut on = format!("{a} = {b}");
                if join != "full" && self.dice.chance(30) {
                    let both: Vec<Alias> = all.iter().cloned().chain([alias.clone()]).collect();
                    let _ = write!(on, " and {}", self.condition(&both, 0));
                }
                let _ = write!(sql, " {join} join {table} {name} on {on}");
            }
            all.push(alias);
        }
        (sql, all)
    }

    fn aggregate(&mut self, from: &[Alias]) -> String {
        let made = match self.dice.below(8) {
            0 => {
                let name = self.dice.of(&["stddev", "stddev_pop", "variance", "var_pop"]);
                format!("{name}(cast({} as double precision))", self.id(from))
            }
            1 => {
                let text = self.column(from, Text);
                format!(
                    "string_agg({text}, '{}' order by {text}{})",
                    self.dice.of(&[",", " / ", ""]),
                    self.dice.of(&["", " desc"])
                )
            }
            2 => format!("{}({})", self.dice.of(&["bool_and", "bool_or"]), self.column(from, Bool)),
            _ => self.plain_aggregate(from),
        };
        match self.dice.chance(20) {
            true => format!("{made} filter (where {})", self.condition(from, 0)),
            false => made,
        }
    }

    fn plain_aggregate(&mut self, from: &[Alias]) -> String {
        let number = [Int, Decimal, Float][self.dice.below(3)];
        match self.dice.below(7) {
            0 => format!("sum({})", if number == Int { self.id(from) } else { self.expression(from, number, 1) }),
            1 => format!("count(distinct {})", self.any(from).0),
            2 => format!("count({})", self.any(from).0),
            3 => "count(*)".into(),
            4 | 5 => {
                let kind = [Int, Decimal, Float, Text, Date, Time, Zoned, Clock][self.dice.below(8)];
                format!("{}({})", self.dice.of(&["min", "max"]), self.expression(from, kind, 1))
            }
            _ => format!("avg({})", if number == Int { self.id(from) } else { self.column(from, number) }),
        }
    }

    /// The columns of a SELECT, and the rest of it.
    fn body(&mut self) -> (Vec<String>, String) {
        let (from, all) = self.from();
        let only = if self.dice.chance(60) { format!(" where {}", self.condition(&all, 2)) } else { String::new() };
        if self.dice.chance(35) {
            let mut groups: Vec<String> = vec![];
            for _ in 0..[0, 1, 1, 2][self.dice.below(4)] {
                let group = self.any(&all).0;
                if !groups.contains(&group) {
                    groups.push(group);
                }
            }
            let mut list = groups.clone();
            for _ in 0..1 + self.dice.below(3) {
                list.push(self.aggregate(&all));
            }
            let by = if groups.is_empty() { String::new() } else { format!(" group by {}", groups.join(", ")) };
            let having = match self.dice.chance(30) {
                true => format!(" having count(*) {} {}", self.dice.of(&["<", ">", "="]), 1 + self.dice.below(3)),
                false => String::new(),
            };
            return (list, format!(" from {from}{only}{by}{having}"));
        }
        let list = (0..1 + self.dice.below(4))
            .map(|_| {
                let kind = COLUMNS[self.dice.below(COLUMNS.len())].1;
                self.expression(&all, kind, 2)
            })
            .collect();
        (list, format!(" from {from}{only}"))
    }

    fn select(list: &[String], rest: &str, distinct: &str) -> String {
        let list: Vec<String> = list.iter().enumerate().map(|(i, e)| format!("{e} as c{i}")).collect();
        format!("select {distinct}{}{rest}", list.join(", "))
    }

    /// A function over other rows of the result. Where the order matters, the ids make it unique.
    fn window(&mut self, from: &[Alias]) -> String {
        let ids = from.iter().map(|a| format!("{}.id", a.name)).collect::<Vec<_>>().join(", ");
        let kind = [Int, Decimal, Text, Date, Time, Zoned, Clock][self.dice.below(7)];
        let (value, by) = (self.column(from, kind), self.any(from).0);
        let partition = if self.dice.chance(60) { format!("partition by {by}") } else { String::new() };
        let first = [Int, Decimal, Text, Date][self.dice.below(4)];
        let ties = format!("{}{}", self.column(from, first), self.dice.of(&["", " desc", " nulls first", " desc nulls last"]));
        let unique = format!("{partition} order by {ties}, {ids}");
        let frame = self.dice.of(&[
            "",
            " rows between 1 preceding and 1 following",
            " rows between unbounded preceding and current row",
            " rows between current row and unbounded following",
            " rows between unbounded preceding and unbounded following",
        ]);
        match self.dice.below(12) {
            // Whole groups of equal rows, or all that are close.
            9 => {
                let frame =
                    self.dice.of(&["groups between 1 preceding and current row", "groups between current row and 2 following"]);
                format!("sum({}) over ({partition} order by {ties} {frame})", self.id(from))
            }
            10 => {
                let kind = [Int, Decimal][self.dice.below(2)];
                let by = self.column(from, kind);
                let frame = self.dice.of(&[
                    "1 preceding and 1 following",
                    "unbounded preceding and 2 following",
                    "current row and 3 following",
                ]);
                format!("count(*) over ({partition} order by {by}{} range between {frame})", self.dice.of(&["", " desc"]))
            }
            11 => {
                let by = self.column(from, Time);
                let step = self.dice.of(&["1 day", "1 month", "2 hours"]);
                format!(
                    "min({}) over ({partition} order by {by} range between interval '{step}' preceding and current row)",
                    self.id(from)
                )
            }
            0 => format!("row_number() over ({unique})"),
            1 => format!(
                "{}() over ({partition} order by {ties})",
                self.dice.of(&["rank", "dense_rank", "percent_rank", "cume_dist"])
            ),
            2 => format!("ntile(3) over ({unique})"),
            3 => format!("{}({value}) over ({unique})", self.dice.of(&["lag", "lead"])),
            4 => format!("{}({value}, 2) over ({unique})", self.dice.of(&["lag", "lead"])),
            5 => format!("{}({value}) over ({unique}{frame})", self.dice.of(&["first_value", "last_value", "min", "max"])),
            6 => format!("nth_value({value}, 2) over ({unique}{frame})"),
            7 => format!("{} over ({partition})", self.plain_aggregate(from).replace("count(distinct ", "count(")),
            // Equal rows enter together.
            _ => format!("sum({}) over ({partition} order by {ties})", self.id(from)),
        }
    }

    /// What reports use, and is written less often.
    fn report(&mut self) -> Query {
        match self.dice.below(8) {
            6 => {
                let ((a, _), (b, y)) = (self.table("x"), self.table("y"));
                let join = self.dice.of(&["inner", "left", "right", "full"]);
                let (keys, list) = self.dice.of(&[&("id", "id"), &("id, k", "id, k"), &("k", "k"), &("id", "id, x.k, y.k")]);
                let value = self.column(std::slice::from_ref(&y), Text);
                let only = if self.dice.chance(40) { " where id > 2" } else { "" };
                self.finish(
                    format!("select {list}, {value} as t, x.big from {a} x {join} join {b} y using ({keys}){only}"),
                    false,
                )
            }
            7 => {
                let (sa, sb) = (self.dice.below(self.shapes.len()), self.dice.below(self.shapes.len()));
                let side = |w: &mut Self, shape: usize, names: &[&str]| {
                    let q = Alias { name: "q".into(), raw: Some(shape) };
                    let list = names.iter().map(|n| format!("{} as {n}", w.named(&q, n))).collect::<Vec<_>>().join(", ");
                    let name = w.shapes[shape].name;
                    format!("(select {list} from {name}.{} q)", w.dice.of(w.tables))
                };
                let (a, b) = (side(self, sa, &["id", "txt", "k"]), side(self, sb, &["amt", "k", "id"]));
                let join = self.dice.of(&["natural join", "natural left join", "natural right join", "natural full join"]);
                self.finish(format!("select * from {a} a {join} {b} b"), false)
            }
            0 | 1 => {
                let (from, all) = self.from();
                let only = if self.dice.chance(50) { format!(" where {}", self.condition(&all, 1)) } else { String::new() };
                let list = [self.id(&all), self.window(&all), self.window(&all)];
                let sql = Self::select(&list, &format!(" from {from}{only}"), "");
                match self.dice.chance(30) {
                    // The first of each group.
                    true => {
                        let ids = all.iter().map(|a| format!("{}.id", a.name)).collect::<Vec<_>>().join(", ");
                        let (by, value) = (self.any(&all).0, self.any(&all).0);
                        let inner = format!(
                            "select {value} as c0, row_number() over (partition by {by} order by {ids}) as n from {from}{only}"
                        );
                        self.finish(format!("select c0, n from ({inner}) w where n <= 2"), false)
                    }
                    false => self.finish(sql, false),
                }
            }
            2 | 3 => {
                let (from, all) = self.from();
                let only = if self.dice.chance(50) { format!(" where {}", self.condition(&all, 1)) } else { String::new() };
                let (a, mut b) = (self.any(&all).0, self.any(&all).0);
                while a == b {
                    b = self.any(&all).0;
                }
                let by = match self.dice.below(4) {
                    0 => format!("rollup ({a}, {b})"),
                    1 => format!("cube ({a}, {b})"),
                    2 => format!("grouping sets (({a}, {b}), ({b}), ())"),
                    _ => format!("grouping sets (({a}), ({b}))"),
                };
                let mut list = vec![a.clone(), b, self.aggregate(&all)];
                if self.dice.chance(50) {
                    list.push(format!("grouping({a})"));
                }
                let sql = Self::select(&list, &format!(" from {from}{only} group by {by}"), "");
                self.finish(sql, false)
            }
            4 => {
                let (first, x) = self.table("x");
                let (next, y) = self.table("y");
                let (start, sort) = (self.dice.below(4), self.dice.of(&["union all", "union"]));
                let (a, b) = (self.column(std::slice::from_ref(&x), Text), self.column(std::slice::from_ref(&y), Text));
                match self.dice.chance(60) {
                    true => self.finish(
                        format!(
                            "with recursive r as (select cast(x.id as int) as id, 0 as depth, {a} as t from {first} x where x.id <= {start} \
                             {sort} select cast(y.id as int) as id, r.depth + 1 as depth, {b} as t from {next} y inner join r on y.k = r.id \
                             where r.depth < 3) select id, depth, t from r"
                        ),
                        false,
                    ),
                    // The same one twice.
                    false => self.finish(
                        format!(
                            "with r as (select x.id as id, x.k as k, {a} as t from {first} x), s as (select r.k, count(*) as n from r group by r.k) \
                             select r.id, r.t, s.n, o.t as other from r left join s on r.k = s.k left join r o on o.id = r.k"
                        ),
                        false,
                    ),
                }
            }
            _ => {
                let (table, x) = self.table("x");
                let (inner, s) = self.table("s");
                let kind = [Int, Decimal, Text, Date][self.dice.below(4)];
                let (c, own) = (self.column(std::slice::from_ref(&s), kind), self.column(std::slice::from_ref(&x), Text));
                let only = format!("where s.{} = x.{}", self.dice.of(&["id", "k"]), self.dice.of(&["id", "k"]));
                let (join, end) = [("cross join", ""), ("left join", " on true"), ("inner join", " on true")][self.dice.below(3)];
                let inside = match self.dice.chance(60) {
                    true => format!("select count(*) as n, max({c}) as m from {inner} s {only}"),
                    false => format!("select s.id as n, {c} as m from {inner} s {only}"),
                };
                self.finish(format!("select x.id, {own} as t, l.n, l.m from {table} x {join} lateral ({inside}) l{end}"), false)
            }
        }
    }

    pub fn query(&mut self) -> Query {
        if self.dice.chance(25) {
            return self.report();
        }
        if self.dice.chance(12) {
            let kinds: Vec<Kind> = (0..1 + self.dice.below(3)).map(|_| COLUMNS[self.dice.below(COLUMNS.len())].1).collect();
            let sides = [0, 1].map(|_| {
                let (from, all) = self.from();
                let list: Vec<String> = kinds.iter().map(|k| self.column(&all, *k)).collect();
                let only = if self.dice.chance(40) { format!(" where {}", self.condition(&all, 1)) } else { String::new() };
                Self::select(&list, &format!(" from {from}{only}"), "")
            });
            let op = self.dice.of(&["union", "union all", "intersect", "except"]);
            return self.finish(format!("{} {op} {}", sides[0], sides[1]), false);
        }
        let (list, rest) = self.body();
        let distinct = if self.dice.chance(15) { "distinct " } else { "" };
        let sql = Self::select(&list, &rest, distinct);
        if self.dice.chance(12) {
            return self.finish(format!("select count(*) as n, min(c0) as m from ({sql}) w where c0 is not null"), false);
        }
        if self.dice.chance(35) {
            // By every column, so that only equal rows may change places.
            let order =
                (1..=list.len()).map(|i| format!("{i}{}", self.dice.of(&["", "", " desc", " nulls first", " desc nulls last"])));
            let order = order.collect::<Vec<_>>().join(", ");
            let limit = match self.dice.chance(50) {
                true => format!(" limit {}{}", self.dice.below(12), self.dice.of(&["", "", " offset 2"])),
                false => String::new(),
            };
            return self.finish(format!("{sql} order by {order}{limit}"), true);
        }
        self.finish(sql, false)
    }

    /// Joins and groups over the large tables, where each row finds few others.
    pub fn large_query(&mut self) -> Query {
        let shapes: Vec<usize> = (0..2 + self.dice.below(2)).map(|_| self.dice.below(self.shapes.len())).collect();
        let keys = ["id", "big", "gid", "id"];
        let (mut from, mut all) = (String::new(), vec![]);
        for (i, shape) in shapes.into_iter().enumerate() {
            let name = ["x", "y", "z"][i];
            let table = format!("{}.{}", self.shapes[shape].name, self.dice.of(self.tables));
            let alias = Alias { name: name.into(), raw: Some(shape) };
            if i == 0 {
                from = format!("{table} {name}");
            } else {
                let before = ["x", "y"][self.dice.below(i)];
                let (a, b) = (self.dice.of(&keys), self.dice.of(&keys));
                let (a, b) = if (a == "gid") == (b == "gid") { (a, b) } else { ("big", "id") };
                let join = self.dice.of(&["inner", "inner", "left", "right", "full"]);
                let more = match join != "full" && self.dice.chance(30) {
                    true => format!(" and {name}.k < {}", self.constant(Int)),
                    false => String::new(),
                };
                let _ = write!(from, " {join} join {table} {name} on {before}.{a} = {name}.{b}{more}");
            }
            all.push(alias);
        }
        let mut only = match self.dice.below(3) {
            0 => format!(" where {}", self.simple(&all)),
            1 => format!(" where {} and {}", self.simple(&all), self.simple(&all)),
            _ => String::new(),
        };
        if self.dice.chance(35) {
            let (table, s) = self.table("s");
            let c = self.named(&s, "big");
            let word = if only.is_empty() { "where" } else { "and" };
            let not = self.dice.of(&["", "not "]);
            let _ = match self.dice.chance(50) {
                true => write!(only, " {word} x.id {not}in (select {c} from {table} s where s.big is not null and s.k < 50)"),
                false => write!(only, " {word} {not}exists (select 1 from {table} s where {c} = x.id and s.k > 20)"),
            };
        }
        let (mut a, b) = (self.aggregate(&all), self.aggregate(&all));
        // It has no maximum.
        while a.starts_with("bool_") {
            a = self.aggregate(&all);
        }
        if self.dice.chance(25) {
            let (c, t) = (self.id(&all), self.column(&all, Text));
            let sql =
                format!("select {c} as c0, {t} as c1 from {from}{only} order by 1, 2 limit 50 offset {}", self.dice.below(9000));
            return self.finish(sql, true);
        }
        let group = match self.dice.below(5) {
            0 => None,
            1 => Some(self.column(&all, Text)),
            2 => Some(format!("{}.k", all[self.dice.below(all.len())].name)),
            3 => Some(self.id(&all)),
            _ => Some(self.column(&all, Date)),
        };
        let sql = match group {
            None => format!("select {a} as c0, {b} as c1, count(*) as c2 from {from}{only}"),
            Some(g) => format!(
                "select count(*) as n, min(c0) as a, max(c0) as b, sum(c1) as c, max(c2) as d from \
                 (select {g} as c0, count(*) as c1, {a} as c2 from {from}{only} group by {g}) w"
            ),
        };
        self.finish(sql, false)
    }

    fn simple(&mut self, from: &[Alias]) -> String {
        let kind = [Int, Decimal, Float, Text, Date, Time, Bool][self.dice.below(7)];
        let c = self.column(from, kind);
        let op = self.dice.of(&["=", "<>", "<", ">", ">="]);
        format!("({c} {op} {} or {c} is null)", self.constant(kind))
    }

    /// INSERT, UPDATE or DELETE in the table `target` of a shape. `fresh` is an id not yet used.
    pub fn change(&mut self, shape: usize, target: &str, fresh: usize) -> Query {
        let (sql, alias) = self.plain_change(shape, target, fresh);
        // Only a key finds the row again.
        if self.shapes[shape].name == "ch" || !self.dice.chance(35) {
            return self.finish(sql, false);
        }
        let own = [Alias { name: alias.clone(), raw: Some(shape) }];
        let list = (0..1 + self.dice.below(3)).map(|_| {
            let kind = COLUMNS[self.dice.below(COLUMNS.len())].1;
            self.expression(&own, kind, 1)
        });
        let list: Vec<String> = list.collect();
        self.finish(format!("{sql} returning {alias}.id, {}", list.join(", ")), false)
    }

    /// What to do with the rows that are already there.
    fn conflict(&mut self, shape: usize, target: &str, picked: &[(&'static str, Kind)]) -> String {
        if self.dice.chance(30) {
            return self.dice.of(&[" on conflict do nothing", " on conflict (id) do nothing"]).into();
        }
        let own = [Alias { name: target.into(), raw: Some(shape) }];
        let set: Vec<String> = picked
            .iter()
            .take(3)
            .map(|(name, k)| match (self.dice.below(4), k) {
                (0, _) => format!("{name} = {}", self.expression(&own, *k, 1)),
                (1, _) => {
                    // The same type on both sides: some databases keep a boolean as a number.
                    let new = self.shapes[shape].column("excluded", name);
                    format!("{name} = coalesce({}, {new})", self.named(&own[0], name))
                }
                (2, Int) => format!("{name} = {target}.k + excluded.{name}"),
                _ => format!("{name} = excluded.{name}"),
            })
            .collect();
        let only = match self.dice.chance(40) {
            true => format!(" where {}", self.condition(&own, 1)),
            false => String::new(),
        };
        format!(" on conflict (id) do update set {}{only}", set.join(", "))
    }

    /// The statement, and how it calls its table.
    fn plain_change(&mut self, shape: usize, target: &str, fresh: usize) -> (String, String) {
        let table = format!("{}.{target}", self.shapes[shape].name);
        // Without a primary key, the same id could come twice.
        let keyless = self.shapes[shape].name == "ch";
        let picked: Vec<(&'static str, Kind)> = COLUMNS[1..]
            .iter()
            .filter(|c| !matches!(c.0, "gid" | "en" | "js" | "ar"))
            .copied()
            .filter(|_| self.dice.chance(45))
            .collect();
        let picked = if picked.is_empty() { vec![("txt", Text), ("amt", Decimal)] } else { picked };
        let names = picked.iter().map(|c| c.0).collect::<Vec<_>>().join(", ");
        let upsert = !keyless && self.dice.chance(45);
        match self.dice.below(10) {
            0 | 1 => {
                let first = if upsert {
                    1 + self.dice.below(30)
                } else if keyless || self.dice.chance(85) {
                    fresh
                } else {
                    1 + self.dice.below(20)
                };
                let end = if upsert { self.conflict(shape, target, &picked) } else { String::new() };
                let rows: Vec<String> = (0..1 + self.dice.below(4))
                    .map(|i| {
                        let cells: Vec<String> = picked
                            .iter()
                            .map(|(_, k)| if self.dice.chance(20) { "null".into() } else { self.constant(*k) })
                            .collect();
                        format!("({}, {})", first + i, cells.join(", "))
                    })
                    .collect();
                (format!("insert into {table} (id, {names}) values {}{end}", rows.join(", ")), target.into())
            }
            2..=4 => {
                let (from, x) = self.table("x");
                let first = if upsert || !(keyless || self.dice.chance(85)) { self.dice.below(20) } else { fresh };
                let cells: Vec<String> = picked.iter().map(|(_, k)| self.expression(std::slice::from_ref(&x), *k, 1)).collect();
                let only = if self.dice.chance(60) { format!(" where {}", self.condition(&[x], 1)) } else { String::new() };
                // `on` would be the one of a join.
                let only = if only.is_empty() { " where true".into() } else { only };
                let end = if upsert { self.conflict(shape, target, &picked) } else { String::new() };
                let sql = format!(
                    "insert into {table} (id, {names}) select x.id + {first}, {} from {from} x{only}{end}",
                    cells.join(", ")
                );
                (sql, target.into())
            }
            5..=7 => {
                let own = Alias { name: "o".into(), raw: Some(shape) };
                let mut known = vec![own.clone()];
                let mut from = String::new();
                let mut only = String::new();
                if self.dice.chance(35) {
                    let (other, x) = self.table("x");
                    from = format!(" from {other} x");
                    only = format!(" where x.id = o.{}", self.dice.of(&["id", "k"]));
                    known.push(x);
                }
                let set: Vec<String> = picked
                    .iter()
                    .take(3)
                    .map(|(name, k)| match self.dice.chance(35) {
                        true => format!("{name} = {}", self.constant(*k)),
                        false => format!("{name} = {}", self.expression(&known, *k, 1)),
                    })
                    .collect();
                if self.dice.chance(80) {
                    let word = if only.is_empty() { "where" } else { "and" };
                    let _ = write!(only, " {word} {}", self.condition(&known, 1));
                }
                (format!("update {table} as o set {}{from}{only}", set.join(", ")), "o".into())
            }
            _ => {
                let own = Alias { name: target.into(), raw: Some(shape) };
                let only = self.condition(&[own], 1);
                (format!("delete from {table} where {only}"), target.into())
            }
        }
    }
}
