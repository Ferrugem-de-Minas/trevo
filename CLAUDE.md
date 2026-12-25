# Project instructions

- Everything public is in English: commits, pull requests, issues, releases, code and `README.md`. `README.pt-BR.md` is its
  translation: change both in the same commit.
- Commits follow Conventional Commits and say what changed for users. To publish, raise `version` in `Cargo.toml` and
  rewrite `docs/release-notes.md` for users in the same commit; pushing it to `main` publishes the JAR.
- `src/domain` depends on nothing else here, `src/application` only on it, and the ports in `src/application/ports.rs` are what
  `src/infrastructure` implements. `src/interface` puts it together.
- Running something in a database can't change the result. `Trust::Sieve` may bring extra rows, never fewer, and Trevo filters
  again; `Trust::Exact` runs only there. A new type or operator needs a value in the fixtures that would break it, so
  that `filters_agree` and `sources_agree` cover it.
- Never lose data in silence: a value that doesn't fit is an error that names the source and the column.
- A source is read-only until the user writes `writable = true`. A statement is one transaction, unless the user began a longer one,
  and an UPDATE or DELETE by key checks that the rows are still as they were read. Across databases, nobody saves before all of them
  prepared and the decision is in the disk (`src/application/transaction.rs`). URLs may hold passwords: never put one in a message.
- `src/interface/protocol.rs` and `Wire.java`/`Query.java` change together. The JDBC driver has no dependencies and runs on Java 11.
- No code from UnityJDBC, which is proprietary: only what its public manual says that it does.
