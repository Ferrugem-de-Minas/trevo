# Project instructions

- Everything public is in English: commits, pull requests, issues, releases, code and `README.md`. `README.pt-BR.md` is its
  translation: change both in the same commit.
- Commits follow Conventional Commits and say what changed for users. To publish, raise `version` in `Cargo.toml` and
  rewrite `docs/release-notes.md` for users in the same commit; pushing it to `main` publishes the JAR.
- Sending a filter to a database may bring extra rows, never fewer. A new type or operator in `src/pushdown.rs` needs a value in
  `dev/fixtures/` that would break it, so that `sending_filters_never_changes_the_result` covers it.
- Never lose data in silence: a value that doesn't fit is an error that names the source and the column.
- Everything is read-only. URLs may hold passwords: never put one in a message.
- `src/protocol.rs` and `Wire.java`/`Query.java` change together. The JDBC driver has no dependencies and runs on Java 11.
