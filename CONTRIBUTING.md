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

## Replaying documented commands

A `console` block whose line before the fence is `<!-- replay -->` is checked against the build. CI replays every marked block after the Rust tests on each system it checks, using Azuniverse's shared [`replay-docs.py`](https://github.com/monk-eee/azuniverse/blob/242d415a8dc68de64cd3573f4098f30339ea68f6/scripts/replay-docs.py) pinned to a commit ([Azuniverse ADR-0032](https://github.com/monk-eee/azuniverse/blob/242d415a8dc68de64cd3573f4098f30339ea68f6/docs/adr.d/0032-replay-documented-commands-in-every-product.md)). A line starting `$ ` is a command and the lines after it are its output; `[..]` matches any text within a line, a line of `...` any number of lines, and `[version]` the workspace version. Only `azbus` and loopback `curl` run, without a shell. [replay.toml](replay.toml) names the binary, the three ports `serve` announces and the line after which it is ready. When a block fails, correct the page, not the product. To replay locally from the repository root:

```sh
uv run https://raw.githubusercontent.com/monk-eee/azuniverse/242d415a8dc68de64cd3573f4098f30339ea68f6/scripts/replay-docs.py --repo-root .
```

To skip the build, pass `--binary target/debug/azbus`; otherwise the script runs `cargo build --locked`. Don't copy the script into this repository; move the pin in this section and in [rust.yml](.github/workflows/rust.yml) to take a fix.

## Mac checks

Macs are scarce, so pull requests skip the Mac checks. They run on `main` after
every merge, and a release needs them to pass on its exact commit. If they fail,
hang or never get a Mac on `main`, an issue opens automatically. Cancelling a run
by hand doesn't open one. Run them before merging if you change:

- how files or folders are read, written, renamed, locked or deleted
- paths, links or temporary folders
- HTTPS, certificates or keys
- starting or stopping processes
- signals, sockets, pipes or shutdown

To do that, add the `mac` label to the pull request before your next push. The
label keeps the Mac checks on until you remove it. To test a branch without
pushing, run `gh workflow run ci.yml --ref your-branch` and link the run in the
pull request.
