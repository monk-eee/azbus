# Releases and packaging

Azbus ships native binaries for six targets,
a Homebrew formula (`azbus.rb`), `cargo-binstall` metadata, and two crates on
crates.io (`azbus-amqp` and `azbus`).

## Release targets

| Platform | Target triple | Archive |
| --- | --- | --- |
| Linux x64 (glibc) | `x86_64-unknown-linux-gnu` | `azbus-<version>-x86_64-unknown-linux-gnu.tar.gz` |
| Linux ARM64 (glibc) | `aarch64-unknown-linux-gnu` | `azbus-<version>-aarch64-unknown-linux-gnu.tar.gz` |
| macOS Intel | `x86_64-apple-darwin` | `azbus-<version>-x86_64-apple-darwin.tar.gz` |
| macOS Apple Silicon | `aarch64-apple-darwin` | `azbus-<version>-aarch64-apple-darwin.tar.gz` |
| Windows x64 | `x86_64-pc-windows-msvc` | `azbus-<version>-x86_64-pc-windows-msvc.zip` |
| Windows ARM64 | `aarch64-pc-windows-msvc` | `azbus-<version>-aarch64-pc-windows-msvc.zip` |

Linux binaries target `gnu` because `seismograph` (required by `arty`) calls
`libc::backtrace` ([ADR-0004](adr.d/0004-oxidizer-and-arty-runtime.md)).

## Verifying a GitHub release

Every tagged release includes `SHA256SUMS`, an SPDX 2.3 Cargo SBOM
(`azbus-<version>-cargo.spdx.json`), `azbus.rb`, and signed GitHub build
provenance attestations:

```sh
sha256sum --check SHA256SUMS --ignore-missing
gh attestation verify azbus-<version>-x86_64-unknown-linux-gnu.tar.gz --repo monk-eee/azbus
```

## Container image

Releases up to v0.1.3 have no container image. From the next release, the
[release workflow](../.github/workflows/release.yml) publishes
`ghcr.io/monk-eee/azbus` for amd64 and arm64. It uses the binaries from the
Linux archives, runs as user `65532`, and is
[tested](../packaging/smoke_image.py) on both architectures before it is
published with signed build provenance. It doesn't wait for the macOS and
Windows archives. `latest` moves only after the GitHub Release is out.

To build it yourself with the pinned [Dockerfile](../Dockerfile):

```sh
docker build -t azbus:local .
docker run --rm -p 127.0.0.1:10040:10040 -p 127.0.0.1:10041:10041 -p 127.0.0.1:10042:10042 azbus:local \
  serve --bind 0.0.0.0 --in-memory --queue orders
```

## Cutting a release

1. Add a curated `## [X.Y.Z] - YYYY-MM-DD` section to [CHANGELOG.md](../CHANGELOG.md).
2. Preview the release pipeline via **Actions -> Release -> Run workflow** (`workflow_dispatch`) to build all 6 archives, verify the SPDX SBOM and `SHA256SUMS`, and generate `azbus.rb` without publishing.
3. Push tag `vX.Y.Z` to trigger [release.yml](../.github/workflows/release.yml) and publish the signed GitHub Release.
4. When that Release run has finished, publish `azbus-amqp` and then `azbus` from the tag:
   `gh workflow run publish-crates.yml --ref vX.Y.Z -f dry_run=false`. The workflow stops unless the
   tag is on `main` and its own Release run succeeded. A dry run can start from any branch.

To test only the container image, on Linux runners, start the Release workflow with `image_only`.
