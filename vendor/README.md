Two crates of [datafusion-postgres](https://github.com/datafusion-contrib/datafusion-postgres), under the Apache License 2.0:
`arrow-pg` 0.17.0 and `datafusion-pg-catalog` 0.20.0. The code is the published one, without changes. Only their `Cargo.toml` are
different: the published ones turn on every default feature of DataFusion, such as Parquet and four compression libraries, which
Trevo doesn't use and which would make the JAR much larger.

To update them, copy `src` and `pg_catalog_arrow_exports` from the crates, and compare the dependencies.
