//! CSV and Excel files, read as tables.

mod common;

use std::sync::Arc;

use common::{error, rows};
use trevo::application::engine::Engine;
use trevo::infrastructure::{config::Config, sources::Connector};

async fn open(sources: &str) -> Engine {
    let e = Engine::open(&Config::from_toml(&format!("[sources]\n{sources}")).unwrap(), Arc::new(Connector::default())).await;
    let e = e.unwrap();
    for m in e.members.all() {
        assert!(m.tables.is_ok(), "{}: {:?}", m.name, m.tables);
    }
    e
}

async fn failure(url: &str) -> String {
    let config = Config::from_toml(&format!("[sources]\na = '{url}'")).unwrap();
    let e = Engine::open(&config, Arc::new(Connector::default())).await.unwrap();
    let member = e.members.get("a").unwrap();
    member.tables.as_ref().unwrap_err().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn text() {
    let e = open("a = 'file:dev/fixtures/files'\nb = 'file:dev/fixtures/files/europeu.txt?decimal=comma&encoding=latin1'").await;
    assert_eq!(
        rows(&e, "select * from a.produtos order by id").await,
        [
            "1|Ação, d\"água|007|12.500|2026-02-28|2026-02-28T13:14:15.123456|2026-02-28T13:14:15Z|true|12345678901234567890|∅",
            "2|∅|010|-0.005|1900-01-01|1969-12-31T23:59:59|2026-01-01T00:00:00Z|false|1|∅",
            "3|duas\nlinhas|1|3.000|∅|∅|∅|∅|∅|∅",
        ]
    );
    assert_eq!(rows(&e, "select sum(preco), count(*), count(dia) from a.produtos where id < 3").await, ["12.495|2|2"]);
    assert_eq!(rows(&e, "select count(*) from a.produtos").await, ["3"]);
    assert_eq!(rows(&e, "select nome from a.produtos where codigo = '007' limit 1").await, ["Ação, d\"água"]);
    // With a point for the decimals, 10,50 is only text.
    assert_eq!(rows(&e, "select valor from a.europeu order by 1").await, ["-3,25", "10,50"]);
    assert_eq!(rows(&e, "select sum(valor) from b.europeu").await, ["7.25"]);
    let plan = rows(&e, "explain select id from a.produtos").await.join("\n");
    assert!(plan.contains("reading a: rows=3") && plan.contains("\"columns\":[\"id\"]"), "{plan}");
    assert!(error(&e, "select * from remote('a', 'x')").await.contains("no language"));
}

#[tokio::test(flavor = "multi_thread")]
async fn sheets() {
    let e = open("a = 'file:dev/fixtures/files'\nb = 'file:dev/fixtures/files/planilha.xlsx'").await;
    let expected = [
        "1|1|10.5|2026-02-28|2026-02-28T13:14:04.200|true|Ação & reação",
        "2|2|20.0|1900-03-01|2026-02-28T06:00:00|false|7",
        "3|1|∅|∅|∅|∅|∅",
    ];
    assert_eq!(rows(&e, "select * from b.\"Vendas\" order by id").await, expected);
    assert_eq!(rows(&e, "select * from a.\"planilha_Vendas\" order by id").await, expected);
    // The same, saved by LibreOffice.
    for file in ["livre", "antiga"] {
        let sql = format!("select * from a.\"{file}_Vendas\" order by id");
        assert_eq!(rows(&e, &sql).await, expected, "{file}");
    }
    assert_eq!(rows(&e, "select sum(meta) from b.metas").await, ["350"]);
    let joined = "select p.nome, v.valor from a.produtos p join b.\"Vendas\" v on v.cliente_id = p.id where v.id = 1";
    assert_eq!(rows(&e, joined).await, ["Ação, d\"água|10.5"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_lost_in_silence() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name).display().to_string();
    let write = |name: &str, bytes: &[u8]| std::fs::write(dir.path().join(name), bytes).unwrap();
    write("a.csv", b"id,v\n1,2.5\n");
    let e = open(&format!("a = 'file:{0}'\nt = 'file:{0}?types=text&header=false'", at("a.csv"))).await;
    assert_eq!(rows(&e, "select c1, c2 from t.a").await, ["id|v", "1|2.5"]);
    // The file changes after its types were seen.
    write("a.csv", b"id,v\n1,2.5\n2,2.555\n");
    assert!(error(&e, "select * from a.a").await.contains("line 3: the value \"2.555\" doesn't fit"));
    write("a.csv", b"id,v\nx,2.5\n");
    assert!(error(&e, "select * from a.a").await.contains("types=text"));
    e.refresh("a").await.unwrap();
    assert_eq!(rows(&e, "select * from a.a").await, ["x|2.5"]);

    write("latin.csv", b"nome\nA\xe7\xe3o\n");
    assert!(failure(&format!("file:{}", at("latin.csv"))).await.contains("encoding=latin1"));
    write("torto.csv", b"a,b\n1\n");
    assert!(failure(&format!("file:{}", at("torto.csv"))).await.contains("torto.csv"));
    assert!(failure(&format!("file:{}", at("nada.csv"))).await.contains("nada.csv"));
    write(
        "largo.csv",
        &"a;b\nç;1\n".encode_utf16().flat_map(u16::to_le_bytes).fold(vec![0xff, 0xfe], |mut all, b| {
            all.push(b);
            all
        }),
    );
    let e = open(&format!("a = 'file:{}'\nl = 'file:{}?encoding=latin1'", at("largo.csv"), at("latin.csv"))).await;
    assert_eq!(rows(&e, "select a, b from a.largo").await, ["ç|1"]);
    assert_eq!(rows(&e, "select nome from l.latin").await, ["Ação"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn many_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("muitos.csv");
    let text: String = (0..100_000).map(|i| format!("{i};{}\n", i % 7)).collect();
    std::fs::write(&path, format!("id;resto\n{text}")).unwrap();
    let e = open(&format!("a = 'file:{}'", path.display())).await;
    assert_eq!(rows(&e, "select count(*), sum(id) from a.muitos").await, ["100000|4999950000"]);
    assert_eq!(rows(&e, "select count(*) from (select id from a.muitos limit 9000) x").await, ["9000"]);
}
