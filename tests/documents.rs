//! Sources that don't speak SQL. MongoDB is a real one; Splunk and ServiceNow
//! are small servers here, that answer what the documentation of each describes.

mod common;

use std::sync::{Arc, Mutex};

use common::{configured, error, filters_agree, rows};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use trevo::application::engine::Engine;
use trevo::infrastructure::{config::Config, sources::Connector};

#[tokio::test(flavor = "multi_thread")]
async fn mongo_filters_never_change_the_result() {
    let plain = |t: &str| t.to_string();
    let (Some(e), Some(apart)) = (configured(plain).await, configured(|t| format!("run_at_source = false\n{t}")).await) else {
        return;
    };
    let checked = filters_agree(&e, &apart, &["loja.produtos"]).await;
    assert!(checked > 150, "only {checked}");
}

#[tokio::test(flavor = "multi_thread")]
async fn mongo() {
    let Some(e) = configured(str::to_string).await else { return };
    let sql =
        "select nome, preco, qtd, grande, ativo, misto, codigo, local_cidade, local_uf, tags from loja.produtos order by _id";
    assert_eq!(
        rows(&e, sql).await,
        [
            "Ana|12.34000000000000000000|5|9007199254740993|true|a|123|São Paulo|SP|[\"x\",\"y\"]",
            "ana|-0.05000000000000000000|-1|-1|false|7|x|Belo Horizonte|∅|[]",
            "∅|∅|∅|∅|∅|∅|∅|∅|∅|∅",
            "d'água \\ \"x\"|∅|0|0|∅|{\"a\":1}|true|∅|∅|∅",
        ]
    );
    // An array of documents is a table of its own.
    let sql =
        "select p.nome, i.sku, i.n from loja.produtos_itens i join loja.produtos p on p._id = i.parent_id order by position";
    assert_eq!(rows(&e, sql).await, ["Ana|a|1", "Ana|b|2"]);
    assert_eq!(rows(&e, "select count(*) from loja.vendas where valor > 9999").await, ["2"]);
    let plan = rows(&e, "explain select * from loja.vendas where cliente_id = 7 and valor > 10").await.join("\n");
    assert!(plan.contains("\"$match\"") && plan.contains("cliente_id") && plan.contains("$project"), "{plan}");
    // With another database, sending the keys.
    let sql = "select c.nome, count(*), sum(v.valor) from loja.vendas v join crm.clientes c on c.id = v.cliente_id group by 1 order by 1";
    assert_eq!(rows(&e, sql).await, ["Ana|200|995100.0", "José|200|995300.0", "ana|200|995200.0"]);
    let plan = rows(&e, &format!("explain analyze {sql}")).await.join("\n");
    assert!(plan.contains("\"$in\""), "{plan}");
    let native = r#"{"aggregate": "vendas", "pipeline": [{"$group": {"_id": null, "n": {"$sum": 1}}}]}"#;
    assert_eq!(rows(&e, &format!("select n from remote('loja', '{native}')")).await, ["20000"]);
    let writes = r#"{"aggregate": "vendas", "pipeline": [{"$out": "x"}]}"#;
    assert!(error(&e, &format!("select * from remote('loja', '{writes}')")).await.contains("only reads"));
}

type Requests = Arc<Mutex<Vec<String>>>;

/// Answers each request with (extra headers, body), and keeps what was asked.
async fn server(answer: impl Fn(&str) -> (String, String) + Send + Sync + 'static) -> (u16, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = Requests::default();
    let (seen, answer) = (requests.clone(), Arc::new(answer));
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let (seen, answer) = (seen.clone(), answer.clone());
            tokio::spawn(async move {
                let mut data = vec![];
                let text = loop {
                    let mut chunk = [0; 4096];
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    data.extend(&chunk[..n]);
                    let text = String::from_utf8_lossy(&data).to_string();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        if n == 0 {
                            return;
                        }
                        continue;
                    };
                    let head = head.to_lowercase();
                    let length = head.split("content-length: ").nth(1).and_then(|l| l.lines().next()?.trim().parse().ok());
                    if body.len() >= length.unwrap_or(0) || n == 0 {
                        break text;
                    }
                };
                let text: String = url::form_urlencoded::parse(format!("x={}", text.replace('&', "%26")).as_bytes())
                    .map(|(_, v)| v.into_owned())
                    .collect();
                seen.lock().unwrap().push(text.clone());
                let (headers, body) = answer(&text);
                let status = if body.contains("\"error\"") { "401 Unauthorized" } else { "200 OK" };
                let head = format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n", body.len());
                let _ = socket.write_all((head + &body).as_bytes()).await;
            });
        }
    });
    (port, requests)
}

async fn open(name: &str, url: String) -> Engine {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = Config::from_toml(&format!("[sources]\n{name} = '{url}'")).unwrap();
    let e = Engine::open(&config, Arc::new(Connector::default())).await.unwrap();
    assert!(e.members.all()[0].tables.is_ok(), "{:?}", e.members.all()[0].tables);
    e
}

fn last(requests: &Requests) -> String {
    requests.lock().unwrap().last().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn splunk() {
    let (port, requests) = server(|request| {
        let body = if request.starts_with("GET /services/data/indexes") {
            r#"{"entry": [{"name": "web", "content": {"totalEventCount": "3"}}, {"name": "_internal", "content": {}}, {"name": "vazio", "content": {"totalEventCount": 0}}]}"#
        } else if request.contains("vazio") {
            ""
        } else if request.contains("quebra") {
            "{\"preview\":false,\"result\":{\"a\":\"1\"}}\n{\"messages\":[{\"type\":\"FATAL\",\"text\":\"Unknown search command\"}]}"
        } else {
            "{\"preview\":true,\"result\":{\"_time\":\"2020-01-01T00:00:00.000-03:00\",\"status\":\"previa\"}}\n\
             {\"preview\":false,\"offset\":0,\"result\":{\"_time\":\"2026-02-28T10:14:15.123-03:00\",\"status\":\"200\",\"uri\":\"/a\"}}\n\
             {\"preview\":false,\"offset\":1,\"result\":{\"_time\":\"2026-02-28T10:14:16.000-03:00\",\"status\":\"404\",\"uri\":[\"/b\",\"/c\"]}}\n\n\
             {\"preview\":false,\"offset\":2,\"lastrow\":true,\"result\":{\"_time\":\"2026-02-28T10:14:17.000-03:00\",\"status\":\"OK\"}}"
        };
        (String::new(), body.into())
    })
    .await;
    let e = open("logs", format!("splunk://:segredo@127.0.0.1:{port}/?http=true&earliest=-7d")).await;
    let all = "select _time, status, uri from logs.web order by 1";
    let expected = ["2026-02-28T13:14:15.123Z|200|/a", "2026-02-28T13:14:16Z|404|[\"/b\",\"/c\"]", "2026-02-28T13:14:17Z|OK|∅"];
    assert_eq!(rows(&e, all).await, expected);
    assert!(
        last(&requests).to_lowercase().contains("authorization: bearer segredo") && last(&requests).contains("earliest_time=-7d")
    );
    // This server ignores the filters, and Splunk ignores case. Trevo ignores nothing.
    let sql = "select uri from logs.web where status = '200' and _time >= timestamp '2026-02-28 13:14:15' and _time < timestamp '2026-02-28 14:00:00'";
    assert_eq!(rows(&e, sql).await, ["/a"]);
    let sent = last(&requests);
    for part in [
        "search index=\"web\"",
        "status=\"200\"",
        "earliest=1772284455",
        "latest=1772287201",
        "| table \"_time\", \"status\", \"uri\"",
    ] {
        assert!(sent.contains(part), "{part} in {sent}");
    }
    assert_eq!(rows(&e, "select count(*) from logs.web where status = 'ok'").await, ["0"]);
    assert_eq!(rows(&e, "select count(*) from logs.web").await, ["3"]);
    assert_eq!(e.members.all()[0].tables.as_ref().unwrap().len(), 1);
    let failure = error(&e, "select * from remote('logs', 'index=web | quebra')").await;
    assert_eq!(failure, "source logs: Unknown search command");
}

#[tokio::test(flavor = "multi_thread")]
async fn servicenow() {
    let (port, requests) = server(|request| {
        let line = request.lines().next().unwrap();
        if line.contains("/sys_db_object") {
            let both = r#"{"name": "incident", "super_class.name": "task"}"#;
            let parent = r#"{"name": "task", "super_class.name": ""}"#;
            return (String::new(), format!("{{\"result\": [{}]}}", if line.contains("nameINincident") { both } else { parent }));
        }
        if line.contains("/sys_dictionary") {
            let field = |t: &str, n: &str, k: &str| format!(r#"{{"name": "{t}", "element": "{n}", "internal_type": "{k}"}}"#);
            let fields = [
                field("task", "number", "string"),
                field("task", "active", "boolean"),
                field("task", "opened_at", "glide_date_time"),
                field("incident", "severity", "integer"),
            ];
            return (String::new(), format!("{{\"result\": [{}]}}", fields.join(",")));
        }
        // 2500 records in pages, of which the user can't see one per page.
        let number = |name: &str| line.split(name).nth(1).unwrap().split(['&', ' ']).next().unwrap().parse::<usize>().unwrap();
        let (limit, offset) = (number("sysparm_limit="), number("sysparm_offset="));
        let records = (offset + 1..(offset + limit).min(2500)).map(|i| {
            let opened = if i == 7 { "" } else { "2026-02-28 13:14:15" };
            format!(
                r#"{{"sys_id": "id{i}", "number": "INC{i}", "active": "true", "opened_at": "{opened}", "severity": "{}"}}"#,
                i % 3
            )
        });
        ("X-Total-Count: 2500\r\n".into(), format!("{{\"result\": [{}]}}", records.collect::<Vec<_>>().join(",")))
    })
    .await;
    let e = open("sn", format!("servicenow://eu:senha@127.0.0.1:{port}/?http=true&tables=incident")).await;
    assert_eq!(rows(&e, "select count(*) from sn.incident").await, ["2497"]);
    let sql = "select number, active, opened_at, severity from sn.incident where number in ('INC7', 'INC8') order by 1";
    assert_eq!(rows(&e, sql).await, ["INC7|true|∅|1", "INC8|true|2026-02-28T13:14:15Z|2"]);
    let sent = last(&requests);
    assert!(
        sent.contains("numberININC7,INC8^ORDERBYsys_id") && sent.contains("sysparm_fields=number,active,opened_at,severity"),
        "{sent}"
    );
    assert_eq!(rows(&e, "select count(*) from sn.incident where severity >= 1 and number <> 'a^b'").await, ["1664"]);
    assert!(last(&requests).contains("severity>=1^ORDERBY"), "{}", last(&requests));
    // It can't be written in the query of ServiceNow, so it isn't sent.
    assert_eq!(rows(&e, "select count(*) from sn.incident where number = 'a^ORactive=true'").await, ["0"]);
    assert!(!last(&requests).contains("^OR"), "{}", last(&requests));
    assert_eq!(rows(&e, "select number from sn.incident limit 2").await.len(), 2);
}
