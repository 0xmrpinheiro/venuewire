# Contributing

Thanks for helping. Before opening a pull request:

```sh
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

- One change per pull request, with a line in `CHANGELOG.md` under
  `Unreleased`.
- A change to how a venue is parsed or synced needs a recorded fixture under
  `fixtures/<venue>/` that shows it.
- When you rely on a venue's documented behaviour, link the page and the date
  you read it in a doc comment. Exchanges change their APIs often.
