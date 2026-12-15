# Contributing to Azbus

Thank you for contributing to Azbus. Please read [AGENTS.md](AGENTS.md),
[docs/specs/azbus.md](docs/specs/azbus.md), and [docs/adr.d/README.md](docs/adr.d/README.md)
before opening a pull request.

## Commits and licensing

- All contributions are dual-licensed under `MIT OR Apache-2.0`.
- Use conventional commit subjects (`feat:`, `fix:`, `docs:`, `refactor:`, `test:`, `chore:`).
- Sign off commits with DCO (`git commit -s`).

## Validation

Run these checks locally before opening or merging a PR:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo deny --all-features --locked check
uv run scripts/audit-docs.py
uv run scripts/audit-file-size.py
uv run scripts/audit-packages.py
uv run scripts/test_audits.py
```

On Windows, set `CARGO_TARGET_DIR` to a local cache directory (for example on drive `D:`)
rather than committing machine-specific paths.
