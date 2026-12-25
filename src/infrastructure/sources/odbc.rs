//! Any database with an ODBC driver. The driver manager of the system (unixODBC,
//! or the one that comes with Windows) is only loaded when a source asks for it.
//!
//! `odbc:` and a connection string: `odbc:DSN=sales` or `odbc:Driver={...};Server=...`.

use std::ffi::c_void;
use std::sync::OnceLock;

use async_trait::async_trait;

use super::foreign::*;
use super::*;
use crate::domain::json;
use crate::domain::values::Value;

type Handle = *mut c_void;
type Ret = i16;

const SUCCESS: Ret = 0;
const WITH_INFO: Ret = 1;
const NO_DATA: Ret = 100;
const ENV: i16 = 1;
const DBC: i16 = 2;
const STMT: i16 = 3;
/// The length says that the text ends in a zero.
const NTS: i32 = -3;
const NULL: isize = -1;
const NO_TOTAL: isize = -4;

macro_rules! functions {
    ($($name:ident: fn($($arg:ty),*);)*) => {
        /// The functions of the driver manager that Trevo uses, by their own names.
        #[allow(non_snake_case)]
        struct Manager {
            $($name: unsafe extern "system" fn($($arg),*) -> Ret,)*
            /// The common ancestor of every connection.
            env: usize,
            _library: libloading::Library,
        }

        #[allow(non_snake_case)]
        impl Manager {
            fn load(library: libloading::Library) -> Result<Manager, String> {
                // SAFETY: the signatures are the ones of the ODBC 3 standard, and the library lives as long as they do.
                unsafe {
                    $(let $name = *library.get(concat!(stringify!($name), "\0").as_bytes()).map_err(|e| e.to_string())?;)*
                    Ok(Manager { $($name,)* env: 0, _library: library })
                }
            }
        }
    };
}

functions! {
    SQLAllocHandle: fn(i16, Handle, *mut Handle);
    SQLFreeHandle: fn(i16, Handle);
    SQLSetEnvAttr: fn(Handle, i32, Handle, i32);
    SQLSetConnectAttrW: fn(Handle, i32, Handle, i32);
    SQLDriverConnectW: fn(Handle, Handle, *const u16, i16, *mut u16, i16, *mut i16, u16);
    SQLDisconnect: fn(Handle);
    SQLGetInfoW: fn(Handle, u16, *mut c_void, i16, *mut i16);
    SQLGetDiagRecW: fn(i16, Handle, i16, *mut u16, *mut i32, *mut u16, i16, *mut i16);
    SQLExecDirectW: fn(Handle, *const u16, i32);
    SQLPrepareW: fn(Handle, *const u16, i32);
    SQLNumResultCols: fn(Handle, *mut i16);
    SQLDescribeColW: fn(Handle, u16, *mut u16, i16, *mut i16, *mut i16, *mut usize, *mut i16, *mut i16);
    SQLColAttributeW: fn(Handle, u16, u16, *mut c_void, i16, *mut i16, *mut isize);
    SQLFetch: fn(Handle);
    SQLGetData: fn(Handle, u16, i16, *mut c_void, isize, *mut isize);
    SQLRowCount: fn(Handle, *mut isize);
    SQLCancel: fn(Handle);
    SQLEndTran: fn(i16, Handle, i16);
    SQLTablesW: fn(Handle, *const u16, i16, *const u16, i16, *const u16, i16, *const u16, i16);
    SQLColumnsW: fn(Handle, *const u16, i16, *const u16, i16, *const u16, i16, *const u16, i16);
    SQLPrimaryKeysW: fn(Handle, *const u16, i16, *const u16, i16, *const u16, i16);
}

const LIBRARIES: &[&str] = if cfg!(windows) {
    &["odbc32.dll"]
} else if cfg!(target_os = "macos") {
    &["libodbc.2.dylib", "/opt/homebrew/lib/libodbc.2.dylib", "/usr/local/lib/libodbc.2.dylib"]
} else {
    &["libodbc.so.2", "libodbc.so.1", "libodbc.so"]
};

fn manager() -> Result<&'static Manager, String> {
    static MANAGER: OnceLock<Result<Manager, String>> = OnceLock::new();
    let loaded = MANAGER.get_or_init(|| {
        // SAFETY: loading it runs its own initialization, which is what every ODBC program does.
        let library = LIBRARIES.iter().find_map(|name| unsafe { libloading::Library::new(*name) }.ok());
        let library = library.ok_or("there is no ODBC driver manager here; install unixODBC, and the driver of the database")?;
        let mut m = Manager::load(library).map_err(|e| format!("this ODBC driver manager is not complete: {e}"))?;
        let mut env: Handle = std::ptr::null_mut();
        // SAFETY: `env` receives the new handle. 200 asks for ODBC 3.
        let ok = unsafe {
            (m.SQLAllocHandle)(ENV, std::ptr::null_mut(), &mut env) == SUCCESS
                && (m.SQLSetEnvAttr)(env, 200, 3 as Handle, 0) == SUCCESS
        };
        if !ok {
            return Err("the ODBC driver manager doesn't start".into());
        }
        m.env = env as usize;
        Ok(m)
    });
    loaded.as_ref().map_err(String::clone)
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain([0]).collect()
}

fn fine(ret: Ret) -> bool {
    ret == SUCCESS || ret == WITH_INFO
}

impl Manager {
    /// What the driver says about the last failure of a handle.
    fn said(&self, kind: i16, handle: Handle) -> String {
        let (mut state, mut text) = ([0u16; 6], [0u16; 1024]);
        let (mut code, mut size) = (0, 0);
        // SAFETY: the buffers have the sizes that are told.
        let ret =
            unsafe { (self.SQLGetDiagRecW)(kind, handle, 1, state.as_mut_ptr(), &mut code, text.as_mut_ptr(), 1024, &mut size) };
        match fine(ret) {
            true => String::from_utf16_lossy(&text[..(size.max(0) as usize).min(1023)]).trim().to_string(),
            false => "the ODBC driver failed without saying why".into(),
        }
    }
}

struct Connection {
    m: &'static Manager,
    dbc: Handle,
    connected: bool,
}

// SAFETY: ODBC lets any thread use a handle, one at a time, and nobody shares a Connection.
unsafe impl Send for Connection {}

impl Drop for Connection {
    fn drop(&mut self) {
        // SAFETY: the statements borrow the connection, so they are already gone.
        unsafe {
            if self.connected {
                // Without effect if there is no transaction.
                (self.m.SQLEndTran)(DBC, self.dbc, 1);
                (self.m.SQLDisconnect)(self.dbc);
            }
            (self.m.SQLFreeHandle)(DBC, self.dbc);
        }
    }
}

impl Connection {
    fn open(text: &str, write: bool) -> Result<Connection, String> {
        let m = manager()?;
        let mut dbc: Handle = std::ptr::null_mut();
        let text = wide(text);
        // SAFETY: the handles are valid, and the text ends in a zero.
        unsafe {
            if !fine((m.SQLAllocHandle)(DBC, m.env as Handle, &mut dbc)) {
                return Err(m.said(ENV, m.env as Handle));
            }
            let mut connection = Connection { m, dbc, connected: false };
            // Login timeout. Then read-only or not, which is a hint; and a transaction, only for who writes.
            (m.SQLSetConnectAttrW)(dbc, 103, CONNECT_TIMEOUT.as_secs() as usize as Handle, 0);
            (m.SQLSetConnectAttrW)(dbc, 101, usize::from(!write) as Handle, 0);
            let none = std::ptr::null_mut();
            let mut size = 0;
            let ret = (m.SQLDriverConnectW)(dbc, none, text.as_ptr(), NTS as i16, std::ptr::null_mut(), 0, &mut size, 0);
            if !fine(ret) {
                return Err(m.said(DBC, dbc));
            }
            connection.connected = true;
            if write && !fine((m.SQLSetConnectAttrW)(dbc, 102, std::ptr::null_mut(), 0)) {
                return Err(format!("no transactions: {}", m.said(DBC, dbc)));
            }
            Ok(connection)
        }
    }

    fn info(&self, what: u16) -> String {
        let mut text = [0u16; 256];
        let mut size = 0;
        // SAFETY: the size of the buffer is in bytes.
        let ret = unsafe { (self.m.SQLGetInfoW)(self.dbc, what, text.as_mut_ptr().cast(), 512, &mut size) };
        match fine(ret) {
            true => String::from_utf16_lossy(&text[..(size.max(0) as usize / 2).min(255)]),
            false => String::new(),
        }
    }

    fn number(&self, what: u16) -> u32 {
        let (mut value, mut size) = (0u32, 0);
        // SAFETY: these are numbers of 16 or of 32 bits, and every platform of Trevo starts by the low ones.
        unsafe { (self.m.SQLGetInfoW)(self.dbc, what, (&raw mut value).cast(), 4, &mut size) };
        value
    }

    fn statement(&self) -> Result<Statement<'_>, String> {
        let mut stmt: Handle = std::ptr::null_mut();
        // SAFETY: `stmt` receives the new handle.
        match fine(unsafe { (self.m.SQLAllocHandle)(STMT, self.dbc, &mut stmt) }) {
            true => Ok(Statement { m: self.m, stmt, _connection: std::marker::PhantomData }),
            false => Err(self.m.said(DBC, self.dbc)),
        }
    }

    fn run(&self, sql: &str) -> Result<Statement<'_>, String> {
        let s = self.statement()?;
        s.execute(sql)?;
        Ok(s)
    }
}

struct Statement<'a> {
    m: &'static Manager,
    stmt: Handle,
    _connection: std::marker::PhantomData<&'a Connection>,
}

impl Drop for Statement<'_> {
    fn drop(&mut self) {
        // SAFETY: nobody else has it: `Stop` forgets it before.
        unsafe { (self.m.SQLFreeHandle)(STMT, self.stmt) };
    }
}

/// A column: its name, the name of its type, and the code, size and scale of it.
type Described = (String, String, (i32, i32, i32));

#[repr(C)]
#[derive(Default)]
struct Moment {
    year: i16,
    month: u16,
    day: u16,
    hour: u16,
    minute: u16,
    second: u16,
    /// Billionths.
    fraction: u32,
}

impl Statement<'_> {
    fn check(&self, ret: Ret) -> Result<(), String> {
        match fine(ret) {
            true => Ok(()),
            false => Err(self.m.said(STMT, self.stmt)),
        }
    }

    fn execute(&self, sql: &str) -> Result<(), String> {
        let sql = wide(sql);
        // SAFETY: the text ends in a zero.
        let ret = unsafe { (self.m.SQLExecDirectW)(self.stmt, sql.as_ptr(), NTS) };
        // A change that found no rows.
        if ret == NO_DATA {
            Ok(())
        } else {
            self.check(ret)
        }
    }

    fn next(&self) -> Result<bool, String> {
        // SAFETY: the handle is valid.
        let ret = unsafe { (self.m.SQLFetch)(self.stmt) };
        if ret == NO_DATA {
            Ok(false)
        } else {
            self.check(ret).map(|_| true)
        }
    }

    /// Pieces of a long value, until it ends. `None` is NULL.
    fn pieces<T: Copy + Default>(&self, i: usize, kind: i16, zero: usize) -> Result<Option<Vec<T>>, String> {
        let one = std::mem::size_of::<T>();
        let mut all = vec![];
        let mut buffer = vec![T::default(); 2048];
        loop {
            let (room, mut left) = ((buffer.len() * one) as isize, 0isize);
            // SAFETY: the driver writes at most `room` bytes.
            let ret = unsafe { (self.m.SQLGetData)(self.stmt, i as u16 + 1, kind, buffer.as_mut_ptr().cast(), room, &mut left) };
            if ret == NO_DATA {
                return Ok(Some(all));
            }
            self.check(ret)?;
            if left == NULL {
                return Ok(None);
            }
            let full = buffer.len() - zero;
            let cut = ret == WITH_INFO && (left == NO_TOTAL || left as usize > full * one);
            if left < 0 && !cut {
                return Err("the ODBC driver gave a value without its size".into());
            }
            let count = if cut { full } else { (left as usize / one).min(full) };
            all.extend_from_slice(&buffer[..count]);
            if !cut {
                return Ok(Some(all));
            }
            if buffer.len() < 512 * 1024 {
                buffer = vec![T::default(); buffer.len() * 4];
            }
        }
    }

    fn text(&self, i: usize) -> Result<Option<String>, String> {
        // SQL_C_WCHAR
        let found = self.pieces::<u16>(i, -8, 1)?;
        found.map(|t| String::from_utf16(&t).map_err(|_| "the ODBC driver gave a text that is not Unicode".into())).transpose()
    }

    fn fixed<T: Default>(&self, i: usize, kind: i16) -> Result<Option<T>, String> {
        let (mut value, mut size) = (T::default(), 0isize);
        // SAFETY: `T` is what `kind` says that the driver must write.
        let ret = unsafe {
            (self.m.SQLGetData)(
                self.stmt,
                i as u16 + 1,
                kind,
                (&raw mut value).cast(),
                std::mem::size_of::<T>() as isize,
                &mut size,
            )
        };
        self.check(ret)?;
        Ok((size != NULL).then_some(value))
    }

    fn int(&self, i: usize) -> Result<Option<i64>, String> {
        // SQL_C_SBIGINT
        self.fixed(i, -25)
    }

    fn value(&self, i: usize, ty: ColType) -> Result<Value, String> {
        let bad = |t: &str| format!("the ODBC driver gave {t:?} for a column of another type");
        Ok(match ty {
            ColType::Bool | ColType::Int16 | ColType::Int32 | ColType::Int64 => self.int(i)?.map_or(Value::Null, Value::Int),
            // SQL_C_DOUBLE
            ColType::Float64 => self.fixed::<f64>(i, 8)?.map_or(Value::Null, Value::Float),
            // Through text, so that 0.1 stays 0.1. SQL_C_FLOAT.
            ColType::Float32 => match self.fixed::<f32>(i, 7)? {
                Some(v) => Value::Float(v.to_string().parse().unwrap_or(f64::NAN)),
                None => Value::Null,
            },
            ColType::Decimal(..) => match self.text(i)? {
                // Some leave the zero out.
                Some(t) => {
                    let (sign, digits) = t.trim().strip_prefix('-').map_or(("", t.trim()), |d| ("-", d));
                    Value::Text(format!("{sign}{}{digits}", if digits.starts_with('.') { "0" } else { "" }))
                }
                None => Value::Null,
            },
            ColType::Text => self.text(i)?.map_or(Value::Null, Value::Text),
            // SQL_C_BINARY
            ColType::Binary => self.pieces::<u8>(i, -2, 0)?.map_or(Value::Null, Value::Bytes),
            // SQL_C_TYPE_TIMESTAMP, which a date also becomes.
            ColType::Date | ColType::Timestamp => match self.fixed::<Moment>(i, 93)? {
                Some(m) => {
                    let day = crate::domain::calendar::days(m.year as i64, m.month as i64, m.day as i64);
                    let seconds = (m.hour as i64 * 60 + m.minute as i64) * 60 + m.second as i64;
                    let micros = seconds * 1_000_000 + m.fraction as i64 / 1000;
                    Value::Int(if ty == ColType::Date { day } else { day * 86_400_000_000 + micros })
                }
                None => Value::Null,
            },
            ColType::Time => match self.text(i)? {
                Some(t) => {
                    let micros = crate::domain::calendar::parse_timestamp(&format!("1970-01-01 {}", t.trim()));
                    Value::Int(micros.ok_or_else(|| bad(&t))?)
                }
                None => Value::Null,
            },
            ColType::TimestampTz => match self.text(i)? {
                Some(t) => {
                    // The space before the offset is of SQL Server.
                    let packed = t.trim().replacen(" +", "+", 1).replacen(" -", "-", 1);
                    Value::Int(json::moment(&packed).ok_or_else(|| bad(&t))?)
                }
                None => Value::Null,
            },
        })
    }

    fn columns(&self) -> Result<Vec<Described>, String> {
        let mut count = 0;
        // SAFETY: `count` receives the answer.
        self.check(unsafe { (self.m.SQLNumResultCols)(self.stmt, &mut count) })?;
        let mut columns = vec![];
        for i in 1..=count.max(0) as u16 {
            let (mut name, mut native) = ([0u16; 256], [0u16; 128]);
            let (mut length, mut code, mut size, mut scale, mut nullable) = (0, 0, 0usize, 0, 0);
            // SAFETY: the buffers have the sizes that are told: in characters here, in bytes below.
            let ret = unsafe {
                (self.m.SQLDescribeColW)(
                    self.stmt,
                    i,
                    name.as_mut_ptr(),
                    256,
                    &mut length,
                    &mut code,
                    &mut size,
                    &mut scale,
                    &mut nullable,
                )
            };
            self.check(ret)?;
            let (mut bytes, mut number) = (0, 0);
            // SQL_DESC_TYPE_NAME. Without it, the code is enough for most.
            // SAFETY: as above.
            let ret =
                unsafe { (self.m.SQLColAttributeW)(self.stmt, i, 14, native.as_mut_ptr().cast(), 256, &mut bytes, &mut number) };
            let native = if fine(ret) { &native[..(bytes.max(0) as usize / 2).min(127)] } else { &[] };
            let name = String::from_utf16_lossy(&name[..(length.max(0) as usize).min(255)]);
            let size = i32::try_from(size).unwrap_or(0);
            columns.push((name, String::from_utf16_lossy(native), (code as i32, size, scale as i32)));
        }
        Ok(columns)
    }
}

/// Lets another thread stop a statement while it runs.
struct Stop(std::sync::Mutex<Option<(usize, &'static Manager)>>);

impl Stop {
    fn now(&self) {
        // The lock keeps the statement alive during the call.
        if let Some((stmt, m)) = *self.0.lock().unwrap() {
            // SAFETY: SQLCancel is the one function made for being called from another thread.
            unsafe { (m.SQLCancel)(stmt as Handle) };
        }
    }
}

/// What the driver tells about its database.
#[derive(Debug, Clone)]
struct Known {
    product: String,
    dialect: Dialect,
    uppercase: bool,
    schema: String,
}

pub struct Odbc {
    text: String,
    known: OnceLock<Known>,
}

impl std::fmt::Debug for Odbc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Odbc({})", self.product())
    }
}

impl Odbc {
    pub fn new(url: &str) -> Self {
        Self { text: url.strip_prefix("odbc:").unwrap_or(url).into(), known: OnceLock::new() }
    }

    /// The functions of ODBC block, so they run in a thread for that.
    async fn apart<T: Send + 'static>(
        &self,
        write: bool,
        work: impl FnOnce(Connection) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let text = self.text.clone();
        let done = tokio::task::spawn_blocking(move || work(Connection::open(&text, write)?));
        done.await.map_err(|e| format!("the ODBC driver stopped: {e}"))?.map_err(|e| self.discreet(e))
    }

    /// Some drivers repeat the connection string in their messages.
    fn discreet(&self, message: String) -> String {
        let mut message = message.replace(&self.text, "(connection string)");
        for part in self.text.split(';') {
            if let Some((name, value)) = part.split_once('=') {
                if matches!(name.trim().to_lowercase().as_str(), "pwd" | "password") && !value.trim().is_empty() {
                    message = message.replace(value.trim(), "***");
                }
            }
        }
        message
    }

    async fn know(&self) -> Result<Known, String> {
        if let Some(known) = self.known.get() {
            return Ok(known.clone());
        }
        let known = self.apart(false, |c| Ok(know(&c))).await?;
        Ok(self.known.get_or_init(|| known).clone())
    }
}

fn know(c: &Connection) -> Known {
    let (product, quote) = (c.info(17), c.info(29));
    let dialect = Dialect::from_product(&product, quote.trim().chars().next().unwrap_or('"'));
    // SQL_IDENTIFIER_CASE: 1 is uppercase.
    let uppercase = c.number(28) == 1;
    let schema = match product.to_lowercase() {
        p if p.contains("sql server") => "dbo".into(),
        p if p.contains("postgres") => "public".into(),
        // The catalog is what it has for a schema.
        p if p.contains("mysql") || p.contains("mariadb") => c.info(16),
        p if p.contains("sqlite") || p.contains("access") => String::new(),
        _ => c.info(47),
    };
    Known { product, dialect, uppercase, schema: named(&lower(&schema, uppercase).unwrap_or(schema)) }
}

impl Known {
    fn column(&self, name: String, native: String, kind: (i32, i32, i32), nullable: bool) -> Column {
        let mut found = column(self.dialect, self.uppercase, name, native, kind, nullable);
        // What the driver of PostgreSQL says of a numeric without a size, which may have more decimals than that.
        if self.product == "PostgreSQL" && found.ty() == ColType::Decimal(28, 6) {
            found.map = Mapping::new(WIDE_DECIMAL, X, Filter::Expr(format!("round({X}, 20)")), None);
        }
        found
    }
}

fn internal(schema: &str) -> bool {
    let schema = schema.to_uppercase();
    matches!(schema.as_str(), "INFORMATION_SCHEMA" | "PG_CATALOG" | "PG_TOAST" | "SYS" | "SYSTEM" | "XDB" | "MDSYS" | "CTXSYS")
        || schema.starts_with("SYSIBM")
        || schema.starts_with("SYSCAT")
}

fn read_tables(c: &Connection, known: &Known) -> Result<Vec<Table>, String> {
    let all = wide("%");
    let none = std::ptr::null();
    // Without a pattern, some only show the schemas of the search path. SQL_SCHEMA_USAGE is 0 where there are none.
    let schemas = c.number(91) != 0;
    let (any, length) = if schemas { (all.as_ptr(), NTS as i16) } else { (none, 0) };
    let place = |s: &Statement| -> Result<String, String> {
        let catalog = s.text(0)?;
        Ok(s.text(1)?.filter(|s| !s.is_empty()).or(catalog).unwrap_or_default())
    };
    // The schema is only part of the name where there are schemas.
    let mut found: Vec<(String, String, bool, Vec<Column>)> = vec![];
    let s = c.statement()?;
    // SAFETY: a null means "any", and the text ends in a zero.
    s.check(unsafe { (s.m.SQLTablesW)(s.stmt, none, 0, any, length, all.as_ptr(), NTS as i16, none, 0) })?;
    while s.next()? {
        let (schema, name, kind) = (place(&s)?, s.text(2)?.unwrap_or_default(), s.text(3)?.unwrap_or_default().to_uppercase());
        let view = kind.contains("VIEW");
        if (view || kind.contains("TABLE")) && !kind.contains("SYSTEM") && !internal(&schema) {
            found.push((schema, name, view, vec![]));
        }
    }
    drop(s);
    let s = c.statement()?;
    // SAFETY: as above.
    let ret = unsafe { (s.m.SQLColumnsW)(s.stmt, none, 0, any, length, all.as_ptr(), NTS as i16, all.as_ptr(), NTS as i16) };
    s.check(ret)?;
    while s.next()? {
        let (schema, table, name) = (place(&s)?, s.text(2)?.unwrap_or_default(), s.text(3)?.unwrap_or_default());
        let code = s.int(4)?.unwrap_or(0) as i32;
        let native = s.text(5)?.unwrap_or_default();
        let (size, scale) = (s.int(6)?.unwrap_or(0) as i32, s.int(8)?.map_or(-1, |n| n as i32));
        let nullable = s.int(10)?.unwrap_or(1) != 0;
        if let Some(t) = found.iter_mut().find(|t| t.0 == schema && t.1 == table) {
            t.3.push(known.column(name, native, (code, size, scale), nullable));
        }
    }
    drop(s);
    let mut tables = vec![];
    for (schema, name, is_view, mut columns) in found.into_iter().filter(|t| !t.3.is_empty()) {
        if !is_view {
            keys(c, &schema, &name, &mut columns);
        }
        unique(&mut columns);
        let table = table(&tables, known.dialect, known.uppercase, schema, name, is_view, columns);
        tables.push(table);
    }
    Ok(tables)
}

/// Not every driver knows them, and without them only some UPDATEs are lost.
fn keys(c: &Connection, schema: &str, table: &str, columns: &mut [Column]) {
    let Ok(s) = c.statement() else { return };
    let (schema_text, table) = (wide(schema), wide(table));
    let none = std::ptr::null();
    let ask = |by_schema: bool| {
        let schema = if by_schema { schema_text.as_ptr() } else { none };
        // SAFETY: a null means "any", and the texts end in a zero.
        fine(unsafe {
            (s.m.SQLPrimaryKeysW)(s.stmt, none, 0, schema, if by_schema { NTS as i16 } else { 0 }, table.as_ptr(), NTS as i16)
        })
    };
    if !ask(!schema.is_empty()) {
        return;
    }
    while let Ok(true) = s.next() {
        let (Ok(Some(name)), Ok(Some(place))) = (s.text(3), s.int(4)) else { return };
        let column = columns.iter_mut().find(|c| *c.real.as_ref().unwrap_or(&c.name) == name);
        column.into_iter().for_each(|c| c.pk = Some(place as u16));
    }
}

#[async_trait]
impl Source for Odbc {
    fn dialect(&self) -> Dialect {
        self.known.get().map_or(Dialect::Unknown('"'), |k| k.dialect)
    }

    fn product(&self) -> String {
        self.known.get().map_or("ODBC".into(), |k| k.product.clone())
    }

    fn default_schema(&self) -> String {
        self.known.get().map(|k| k.schema.clone()).unwrap_or_default()
    }

    async fn prepare(&self) -> Result<(), String> {
        self.know().await.map(|_| ())
    }

    async fn tables(&self) -> Result<Vec<Table>, String> {
        let known = self.know().await?;
        self.apart(false, move |c| read_tables(&c, &known)).await
    }

    async fn describe(&self, sql: &str) -> Result<Vec<Column>, String> {
        let (known, text) = (self.know().await?, wide(sql));
        self.apart(false, move |c| {
            let s = c.statement()?;
            // SAFETY: the text ends in a zero.
            s.check(unsafe { (s.m.SQLPrepareW)(s.stmt, text.as_ptr(), NTS) })?;
            let found = s.columns()?.into_iter();
            let mut columns: Vec<_> = found.map(|(name, native, kind)| known.column(name, native, kind, true)).collect();
            unique(&mut columns);
            Ok(columns)
        })
        .await
    }

    async fn stream(&self, sql: &str, columns: &[Column], out: Batches) -> Result<(), String> {
        let stop = Arc::new(Stop(std::sync::Mutex::new(None)));
        let other = stop.clone();
        let guard = StopOnDrop(Some(async move { other.now() }));
        let (sql, columns) = (sql.to_string(), columns.to_vec());
        let done = self.apart(false, move |c| {
            let s = c.statement()?;
            *stop.0.lock().unwrap() = Some((s.stmt as usize, s.m));
            let read = || {
                // Nobody waits for it anymore.
                if out.is_closed() {
                    return Ok(());
                }
                s.execute(&sql)?;
                let mut batch = BatchBuilder::new(&columns);
                while s.next()? {
                    let row = columns.iter().enumerate().map(|(i, c)| s.value(i, c.ty()));
                    batch.push(&row.collect::<Result<Vec<_>, _>>()?)?;
                    if batch.rows == BATCH_ROWS && out.blocking_send(Ok(batch.finish()?)).is_err() {
                        return Ok(());
                    }
                }
                if batch.rows > 0 {
                    let _ = out.blocking_send(Ok(batch.finish()?));
                }
                Ok(())
            };
            let result = read();
            // Before the statement goes away.
            stop.0.lock().unwrap().take();
            result
        });
        let result = done.await;
        guard.finished();
        result
    }

    async fn begin(&self) -> Result<Box<dyn Writer>, String> {
        let connection = self.apart(true, Ok).await?;
        Ok(Box::new(Changing(Some(connection))))
    }
}

/// Dropping it undoes the transaction: see `Connection`.
struct Changing(Option<Connection>);

impl Changing {
    async fn with<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&Connection) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let connection = self.0.take().ok_or("the transaction already ended")?;
        let done = tokio::task::spawn_blocking(move || {
            let result = work(&connection);
            (connection, result)
        });
        let (connection, result) = done.await.map_err(|e| format!("the ODBC driver stopped: {e}"))?;
        self.0 = Some(connection);
        result
    }
}

#[async_trait]
impl Writer for Changing {
    async fn execute(&mut self, sql: &str) -> Result<u64, String> {
        let sql = sql.to_string();
        self.with(move |c| {
            let s = c.run(&sql)?;
            let mut count = 0;
            // SAFETY: `count` receives the answer.
            s.check(unsafe { (s.m.SQLRowCount)(s.stmt, &mut count) })?;
            Ok(count.max(0) as u64)
        })
        .await
    }

    async fn read(&mut self, sql: &str, columns: &[Column]) -> Result<Vec<RecordBatch>, String> {
        let (sql, columns) = (sql.to_string(), columns.to_vec());
        self.with(move |c| {
            let s = c.run(&sql)?;
            let (mut done, mut batch) = (Held::default(), BatchBuilder::new(&columns));
            while s.next()? {
                let row = columns.iter().enumerate().map(|(i, c)| s.value(i, c.ty()));
                batch.push(&row.collect::<Result<Vec<_>, _>>()?)?;
                if batch.rows == BATCH_ROWS {
                    done.push(batch.finish()?)?;
                }
            }
            done.push(batch.finish()?)?;
            Ok(done.batches)
        })
        .await
    }

    async fn commit(mut self: Box<Self>) -> Result<(), String> {
        self.with(|c| {
            // SAFETY: the handle is valid. 0 is commit.
            match fine(unsafe { (c.m.SQLEndTran)(DBC, c.dbc, 0) }) {
                true => Ok(()),
                false => Err(c.m.said(DBC, c.dbc)),
            }
        })
        .await
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), String> {
        let Some(connection) = self.0.take() else { return Ok(()) };
        let _ = tokio::task::spawn_blocking(move || drop(connection)).await;
        Ok(())
    }
}
