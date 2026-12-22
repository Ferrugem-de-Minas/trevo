db = db.getSiblingDB("loja");
db.produtos.insertMany([
  { _id: ObjectId("0123456789abcdef01234567"), nome: "Ana", preco: NumberDecimal("12.34"), qtd: NumberInt(5), grande: NumberLong("9007199254740993"),
    peso: 0.1, ativo: true, criado: ISODate("2026-02-28T13:14:15.123Z"), misto: "a", codigo: "123", local: { cidade: "São Paulo", uf: "SP" },
    tags: ["x", "y"], itens: [{ sku: "a", n: NumberInt(1) }, { sku: "b", n: NumberInt(2) }] },
  { _id: ObjectId("0123456789abcdef01234568"), nome: "ana", preco: NumberDecimal("-0.05"), qtd: NumberInt(-1), grande: NumberLong(-1), peso: -1.5,
    ativo: false, criado: ISODate("1969-12-31T23:59:59.999Z"), misto: NumberInt(7), codigo: "x", local: { cidade: "Belo Horizonte" }, tags: [], itens: [] },
  { _id: ObjectId("0123456789abcdef01234569"), nome: null },
  { _id: ObjectId("0123456789abcdef0123456a"), nome: "d'água \\ \"x\"", qtd: NumberInt(0), grande: NumberLong(0), peso: NumberInt(3), misto: { a: NumberInt(1) }, codigo: "true" },
]);
var muitos = [];
for (var i = 1; i <= 20000; i++) muitos.push({ _id: NumberInt(i), cliente_id: NumberInt(i % 100), valor: i / 2 });
db.vendas.insertMany(muitos);
db.pronto.insertOne({ ok: 1 });
