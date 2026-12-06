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

## Fixtures and conformance

Each venue crate has a `record` example that writes fresh traffic into
`fixtures/<venue>/`, for instance:

```sh
cargo run -p venuewire-okx --example record -- eea BTC-EUR 60
```

The checks in `conformance/` replay those fixtures for every venue the same
way, and `CONFORMANCE.md` is their result. After changing a venue client or a
fixture, write it again; a test fails when it is out of date:

```sh
cargo run -p venuewire-conformance -- replay --write CONFORMANCE.md
```

`cargo run --release -p venuewire-conformance -- live --seconds 60` runs the
nightly live checks from your machine.

## Releasing

1. Set the version in the root `Cargo.toml` (`workspace.package` and the
   `workspace.dependencies` pins), and turn `Unreleased` in `CHANGELOG.md`
   into `## [x.y.z] - YYYY-MM-DD`.
2. Merge that, then push the tag `vx.y.z` on `main`.
3. `release.yml` checks the tag against the version, runs the tests, publishes
   every crate to crates.io in dependency order through Trusted Publishing,
   and creates the GitHub release from the changelog.
