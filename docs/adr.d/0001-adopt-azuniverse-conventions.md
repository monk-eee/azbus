# ADR-0001: Adopt Azuifer and Azuniverse repository conventions

- **Status:** Accepted

## Context

The `az*` local Azure emulator family ([Azuniverse](https://github.com/monk-eee/azuniverse), [Azuifer](https://github.com/monk-eee/azuifer), and [Azcipher](https://github.com/monk-eee/azcipher)) shares strict Rust safety rules, portable stdlib Python audits, dual licensing, and GitHub Actions verification gates. Starting Azbus on the exact same baseline avoids convention drift from the first commit.

## Decision and scope

Azbus adopts the family governance baseline:

- **Toolchain and edition:** Pinned Rust `1.100.0` (`rust-toolchain.toml`), Rust 2024 edition, MSRV `1.100`, committed `Cargo.lock`, public crates.io sources only (`deny.toml`).
- **Safety lints:** `unsafe_code = "forbid"`, `clippy::unwrap_used = "deny"`, and `clippy::expect_used = "deny"` at the workspace root.
- **File size discipline:** `1,000–1,999`-line informational watch band and `2,000`-line hard ceiling enforced by [audit-file-size.py](../../scripts/audit-file-size.py).
- **Documentation and package audits:** Local link/anchor and ADR index sync checked by [audit-docs.py](../../scripts/audit-docs.py); workspace license files, per-crate `README.md`, metadata, and versioned path dependencies checked by [audit-packages.py](../../scripts/audit-packages.py).
- **Licensing and sign-off:** Dual `MIT OR Apache-2.0` everywhere, conventional commits, and DCO sign-off.
- **Portable tooling:** No checked-in PowerShell scripts; Python tooling is stdlib-only and runs via `uv run` or a virtualenv.

## Alternatives and consequences

- **Defer governance until after the first prototype:** Rejected; retrofitting `forbid(unsafe_code)`, `deny(unwrap_used)`, license files, and ADR numbering after code lands creates noisy churn.
- **Consequence:** Every crate carries `README.md`, `LICENSE-MIT`, and `LICENSE-APACHE`, and every change passes `fmt`, `clippy -D warnings`, `cargo test`, `cargo deny`, and the Python audit scripts.

## Verification criteria

- `uv run scripts/audit-docs.py`, `uv run scripts/audit-file-size.py`, `uv run scripts/audit-packages.py`, and `uv run scripts/test_audits.py` exit `0`.
- `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`, `cargo test --locked --workspace --all-features`, and `cargo deny --all-features --locked check` exit `0`.

## Rollout and rollback

Applied in the initial repository bootstrap. Any future convention change supersedes this ADR rather than silently diverging.
