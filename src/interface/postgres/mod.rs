//! `trevo postgres`: the databases as if they were one PostgreSQL, for every program that
//! can talk to it. Each client has an engine of its own, as each JDBC connection does.

mod catalog;
mod keys;
mod session;
mod settings;
mod statements;
mod values;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::Sink;
use pgwire::api::auth::sasl::scram::{gen_salted_password, ScramAuth};
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::{AuthSource, DefaultServerParameterProvider, LoginInfo, Password, StartupHandler};
use pgwire::api::cancel::{CancelHandler, DefaultCancelHandler};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{
    send_describe_response, send_execution_response, send_query_response, send_ready_for_query, ExtendedQueryHandler,
    SimpleQueryHandler,
};
use pgwire::api::results::{DescribePortalResponse, FieldInfo, Response};
use pgwire::api::stmt::QueryParser;
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, ConnectionManager, PgWireConnectionState, PgWireServerHandlers, Type};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::extendedquery::{Describe, Execute, TARGET_TYPE_BYTE_PORTAL};
use pgwire::messages::response::{EmptyQueryResponse, TransactionStatus};
use pgwire::messages::simplequery::Query;
use pgwire::messages::PgWireBackendMessage;
use pgwire::tokio::{process_socket, TlsAcceptor};
use tokio::net::TcpListener;

use crate::application::engine::Engine;
use crate::application::ports::Settings;
use crate::infrastructure::config::{self, Config};
use crate::infrastructure::sources::Connector;
use session::{failure, Prepared, Session};

/// The version that the clients believe to be talking to.
const SERVER_VERSION: &str = "16.6";
const SERVER_VERSION_NUM: &str = "160006";
/// Each client has its engine, with its own memory limit.
const CLIENTS: usize = 100;
/// An engine waits this long, since it opened, for another client. A table created
/// meanwhile would be missing in it.
const FRESH: Duration = Duration::from_secs(60);
const WAITING: usize = 8;
const ITERATIONS: usize = 4096;

/// What all the clients share.
pub struct Shared {
    config: Settings,
    user: String,
    waiting: Mutex<Vec<(Instant, Arc<Engine>)>>,
    all: Mutex<Vec<(Instant, Weak<Engine>)>>,
    /// When somebody last ran a statement of the database itself, such as CREATE TABLE.
    /// An engine that opened before may not know the tables that there are.
    changed: Mutex<Option<Instant>>,
    clients: Arc<ConnectionManager>,
}

impl Shared {
    fn is_fresh(&self, since: Instant) -> bool {
        since.elapsed() < FRESH && self.changed.lock().unwrap().is_none_or(|changed| since > changed)
    }

    fn tables_changed(&self) {
        *self.changed.lock().unwrap() = Some(Instant::now());
    }

    async fn engine(&self) -> Result<Arc<Engine>, String> {
        let old: Vec<_>;
        let ready = {
            let mut waiting = self.waiting.lock().unwrap();
            let (fresh, stale): (Vec<_>, Vec<_>) = waiting.drain(..).partition(|(since, _)| self.is_fresh(*since));
            (*waiting, old) = (fresh, stale);
            waiting.pop()
        };
        drop(old);
        if let Some((_, engine)) = ready {
            return Ok(engine);
        }
        let since = Instant::now();
        let engine = Arc::new(Engine::open(&self.config, Arc::new(Connector::default())).await?);
        let failures: Vec<_> =
            engine.members.all().iter().filter_map(|m| Some(format!("{}: {}", m.name, m.tables.as_ref().err()?))).collect();
        if !failures.is_empty() && failures.len() == engine.members.all().len() {
            return Err(format!("no source is available. {}", failures.join(". ")));
        }
        failures.iter().for_each(|f| eprintln!("warning: a source is unavailable: {f}"));
        engine.recovered.iter().for_each(|text| eprintln!("{text}"));
        let mut all = self.all.lock().unwrap();
        all.retain(|(_, engine)| engine.strong_count() > 0);
        all.push((since, Arc::downgrade(&engine)));
        Ok(engine)
    }

    /// For the next client, as it was when it opened.
    async fn give_back(&self, engine: Arc<Engine>) {
        let since = self.all.lock().unwrap().iter().find(|(_, e)| e.as_ptr() == Arc::as_ptr(&engine)).map(|(since, _)| *since);
        if engine.reset().await.is_err() {
            return;
        }
        let Some(since) = since.filter(|s| self.is_fresh(*s)) else { return };
        let mut waiting = self.waiting.lock().unwrap();
        if waiting.len() < WAITING {
            waiting.push((since, engine));
        }
    }
}

/// The only user. The password is never kept as it is.
struct Login {
    user: String,
    salt: Vec<u8>,
    salted: Vec<u8>,
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Login")
    }
}

#[async_trait]
impl AuthSource for Login {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        if login.user() != Some(&self.user) {
            return Err(PgWireError::InvalidPassword(login.user().unwrap_or_default().into()));
        }
        Ok(Password::new(Some(self.salt.clone()), self.salted.clone()))
    }
}

/// Everything about one connection.
struct Client {
    startup: Arc<SASLAuthStartupHandler<DefaultServerParameterProvider>>,
    cancel: Arc<DefaultCancelHandler>,
    talk: Arc<Talk>,
}

impl PgWireServerHandlers for Client {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.talk.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.talk.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup.clone()
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.cancel.clone()
    }
}

struct Talk(Arc<Session>);

impl Talk {
    /// When COMMIT fails there is no transaction anymore, and the client must know it.
    fn settle<C: ClientInfo>(client: &mut C, prepared: &Prepared, result: PgWireResult<Response>) -> PgWireResult<Response> {
        if result.is_err() && prepared.ends() {
            client.set_transaction_status(TransactionStatus::Idle);
        }
        result
    }

    /// One statement after the other, each answered before the next one runs.
    async fn several<C>(&self, client: &mut C, sql: &str) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use futures::SinkExt;
        let session = &self.0;
        let all = statements::split(sql);
        if all.is_empty() {
            client.feed(PgWireBackendMessage::EmptyQueryResponse(EmptyQueryResponse::new())).await?;
            return Ok(());
        }
        // Together they are saved or not at all, unless they say where the transaction begins and ends.
        let mut together = false;
        if all.len() > 1 && client.transaction_status() == TransactionStatus::Idle {
            let words: Vec<_> = all.iter().map(|one| (statements::command(one), statements::verb(one))).collect();
            use statements::Command::{Begin, Commit, DiscardAll, Rollback};
            let own = |c: &statements::Command| matches!(c, Begin(_) | Commit | Rollback | DiscardAll);
            let changes = |verb: &str| !matches!(verb, "SELECT" | "WITH" | "VALUES" | "EXPLAIN");
            together = !words.iter().any(|(c, _)| c.as_ref().is_ok_and(|c| c.as_ref().is_some_and(own)))
                && words.iter().any(|(c, verb)| matches!(c, Ok(None)) && changes(verb));
        }
        if together {
            session.begin().await?;
        }
        let done = async {
            for one in all {
                let status = client.transaction_status();
                let prepared = session.prepare(one, &[]).await;
                if status == TransactionStatus::Error && !prepared.as_ref().is_ok_and(Prepared::mends) {
                    return Err(session::aborted());
                }
                let prepared = prepared?;
                let result = session.run(&Portal::default(), &prepared, status).await;
                match Self::settle(client, &prepared, result)? {
                    Response::Query(rows) => send_query_response(client, rows, true).await?,
                    Response::Execution(tag) => send_execution_response(client, tag).await?,
                    Response::TransactionStart(tag) => {
                        send_execution_response(client, tag).await?;
                        client.set_transaction_status(TransactionStatus::Transaction);
                    }
                    Response::TransactionEnd(tag) => {
                        send_execution_response(client, tag).await?;
                        client.set_transaction_status(TransactionStatus::Idle);
                    }
                    _ => return Err(failure("XX000", "unexpected answer")),
                }
                if session.mended() {
                    client.set_transaction_status(TransactionStatus::Transaction);
                }
            }
            Ok(())
        };
        let done = done.await;
        if together {
            let ended = session.end(done.is_ok()).await;
            done?;
            return ended;
        }
        done
    }
}

#[async_trait]
impl SimpleQueryHandler for Talk {
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }
        self.0.adopt(client);
        client.set_state(PgWireConnectionState::QueryInProgress);
        self.several(client, &query.query).await?;
        client.set_state(PgWireConnectionState::ReadyForQuery);
        let status = client.transaction_status();
        send_ready_for_query(client, status).await
    }

    async fn do_query<C>(&self, _: &mut C, _: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        Err(failure("XX000", "on_query answers everything"))
    }
}

#[async_trait]
impl ExtendedQueryHandler for Talk {
    type Statement = Prepared;
    type QueryParser = Asked;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(Asked(self.0.clone()))
    }

    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.0.adopt(client);
        self._on_execute(client, message).await?;
        if self.0.mended() {
            client.set_transaction_status(TransactionStatus::Transaction);
        }
        Ok(())
    }

    /// The cursors of DECLARE are portals too.
    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or_default();
        if message.target_type == TARGET_TYPE_BYTE_PORTAL && client.portal_store().get_portal(name).is_none() {
            if let Some(columns) = self.0.cursor(name).await {
                let fields = columns.fields(&Format::UnifiedText)?;
                return send_describe_response(client, &DescribePortalResponse::new(fields)).await;
            }
        }
        self._on_describe(client, message).await
    }

    async fn do_query<C>(&self, client: &mut C, portal: &Portal<Prepared>, _: usize) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let prepared = &portal.statement.statement;
        let result = self.0.run(portal, prepared, client.transaction_status()).await;
        Self::settle(client, prepared, result)
    }
}

struct Asked(Arc<Session>);

#[async_trait]
impl QueryParser for Asked {
    type Statement = Prepared;

    async fn parse_sql<C>(&self, client: &C, sql: &str, types: &[Option<Type>]) -> PgWireResult<Option<Prepared>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let status = client.transaction_status();
        let all = statements::split(sql);
        let one = match all[..] {
            [] => return Ok(None),
            [one] => one,
            _ => return Err(failure("42601", "cannot insert multiple commands into a prepared statement")),
        };
        if status == TransactionStatus::Error
            && !matches!(statements::verb(one).as_str(), "COMMIT" | "END" | "ROLLBACK" | "ABORT")
        {
            return Err(session::aborted());
        }
        self.0.prepare(one, types).await.map(Some)
    }

    fn get_parameter_types(&self, prepared: &Prepared) -> PgWireResult<Vec<Type>> {
        Ok(prepared.params.clone())
    }

    fn get_result_schema(&self, prepared: &Prepared, format: Option<&Format>) -> PgWireResult<Vec<FieldInfo>> {
        prepared.columns.as_ref().map_or(Ok(vec![]), |c| c.fields(format.unwrap_or(&Format::UnifiedText)))
    }
}

fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// The certificate and its key, in PEM.
fn tls(certificate: &[u8], key: &[u8]) -> Result<TlsAcceptor, String> {
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
    let chain = CertificateDer::pem_slice_iter(certificate).collect::<Result<Vec<_>, _>>();
    let chain = chain.map_err(|e| format!("TREVO_TLS_CERT: {e}"))?;
    let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| format!("TREVO_TLS_KEY: {e}"))?;
    #[allow(deprecated)] // the same provider sqlx uses
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(|e| format!("the certificate of TREVO_TLS_CERT and TREVO_TLS_KEY: {e}"))?;
    config.alpn_protocols = vec![b"postgresql".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// The end that the user or the system asks for.
async fn asked_to_stop() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut end) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = end.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// Serves until it is asked to stop.
pub async fn serve(path: &str, address: &str) -> Result<(), String> {
    let config = Config::from_toml(&config::read(path).await?)?;
    let listener = TcpListener::bind(address).await.map_err(|e| format!("can't listen at {address}: {e}"))?;
    let own = listener.local_addr().map_err(|e| e.to_string())?;
    let user = variable("TREVO_USER").unwrap_or_else(|| "trevo".into());
    let said = variable("TREVO_PASSWORD");
    let password = match &said {
        Some(password) => password.clone(),
        None => random_password()?,
    };
    let (certificate, key) = (variable("TREVO_TLS_CERT"), variable("TREVO_TLS_KEY"));
    let pem = |path: String| std::fs::read(&path).map_err(|e| format!("can't read {path}: {e}"));
    let secure = match (certificate, key) {
        (Some(certificate), Some(key)) => Some((pem(certificate)?, pem(key)?)),
        (None, None) => None,
        _ => return Err("TLS needs both TREVO_TLS_CERT and TREVO_TLS_KEY".into()),
    };
    let acceptor = secure.as_ref().map(|(certificate, key)| tls(certificate, key)).transpose()?;
    let shared = Arc::new(Shared {
        config,
        user: user.clone(),
        waiting: Mutex::default(),
        all: Mutex::default(),
        changed: Mutex::default(),
        clients: Arc::new(ConnectionManager::new()),
    });
    // What is wrong with the sources is said now, and the first client finds one ready.
    let first = shared.engine().await?;
    shared.give_back(first).await;
    let shown = if said.is_some() { String::new() } else { format!(":{password}") };
    eprintln!("Trevo is a PostgreSQL at {own}. To connect: psql postgres://{user}{shown}@{own}/trevo");
    if said.is_none() {
        eprintln!("The password changes every time. To choose one, set TREVO_PASSWORD.");
    }
    if !own.ip().is_loopback() && acceptor.is_none() {
        eprintln!("warning: others can reach this address, and without TLS they can read what goes by; set TREVO_TLS_CERT and TREVO_TLS_KEY");
    }
    let salt = random::<16>()?.to_vec();
    let salted = gen_salted_password(&password, &salt, ITERATIONS).map_err(|e| e.to_string())?;
    let mut scram = ScramAuth::new(Arc::new(Login { user, salt, salted }));
    scram.set_iterations(ITERATIONS);
    if let Some((certificate, _)) = &secure {
        // Without it the client only loses one more proof of who the server is.
        let _ = scram.configure_certificate(certificate);
    }
    accept(listener, shared, scram, acceptor).await
}

async fn accept(
    listener: TcpListener,
    shared: Arc<Shared>,
    scram: ScramAuth,
    acceptor: Option<TlsAcceptor>,
) -> Result<(), String> {
    let mut parameters = DefaultServerParameterProvider::default();
    parameters.server_version = SERVER_VERSION.into();
    parameters.time_zone = "UTC".into();
    parameters.date_style = "ISO, MDY".into();
    parameters.is_superuser = false;
    let startup = SASLAuthStartupHandler::new(Arc::new(parameters));
    let startup = Arc::new(startup.with_scram(scram).with_connection_manager(shared.clients.clone()));
    let cancel = Arc::new(DefaultCancelHandler::new(shared.clients.clone()));
    let places = Arc::new(tokio::sync::Semaphore::new(CLIENTS));
    let mut running = tokio::task::JoinSet::new();
    let mut end = std::pin::pin!(asked_to_stop());
    loop {
        while running.try_join_next().is_some() {}
        let (socket, _): (_, SocketAddr) = tokio::select! {
            _ = &mut end => break,
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    // Too many open files, for example, which passes.
                    eprintln!("warning: can't accept a connection: {e}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
            },
        };
        let Ok(place) = places.clone().try_acquire_owned() else {
            eprintln!("warning: there are already {CLIENTS} connections, so another one was refused");
            continue;
        };
        let session = Arc::new(Session::new(shared.clone()));
        let client = Client { startup: startup.clone(), cancel: cancel.clone(), talk: Arc::new(Talk(session.clone())) };
        let acceptor = acceptor.clone();
        running.spawn(async move {
            let _place = place;
            let _ = socket.set_nodelay(true);
            // An error here is the end of the connection.
            let _ = process_socket(socket, acceptor, client).await;
            session.close().await;
        });
    }
    // A COMMIT in several databases may be halfway.
    let all: Vec<_> = shared.all.lock().unwrap().iter().filter_map(|(_, engine)| engine.upgrade()).collect();
    futures::future::join_all(all.iter().map(|engine| engine.ledger.quiet())).await;
    running.shutdown().await;
    Ok(())
}

fn random<const N: usize>() -> Result<[u8; N], String> {
    let mut bytes = [0; N];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes).map_err(|_| "no source of random numbers")?;
    Ok(bytes)
}

fn random_password() -> Result<String, String> {
    Ok(random::<16>()?.iter().map(|b| format!("{b:02x}")).collect())
}
