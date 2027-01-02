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

`azbus.exe` carries a Windows version resource, which code signing and Windows
security tools read. The [build script](../crates/azbus/build.rs) embeds it for
Windows targets only, using [`winresource`](https://crates.io/crates/winresource)
and the resource compiler of the Windows SDK. It takes the file and product
versions from the crate version and the company and copyright from
`crates/azbus/LICENSE-MIT`, so they can't drift. The
[`version_resource` test](../crates/azbus/tests/integration/version_resource.rs)
reads them back from the built executable in the Windows leg of CI. To check a
downloaded executable, run `(Get-Item azbus.exe).VersionInfo | Format-List` in
PowerShell.

## Verifying a GitHub release

Every tagged release includes `SHA256SUMS`, an SPDX 2.3 Cargo SBOM
(`azbus-<version>-cargo.spdx.json`), a source archive
(`azbus-<version>-src.tar.gz`), `azbus.rb`, and signed GitHub build
provenance attestations:

```sh
sha256sum --check SHA256SUMS --ignore-missing
gh attestation verify azbus-<version>-x86_64-unknown-linux-gnu.tar.gz --repo monk-eee/azbus
```

## Container image

From v0.1.4, the
[release workflow](../.github/workflows/release.yml) publishes
`ghcr.io/monk-eee/azbus` for amd64 and arm64. It uses the binaries from the
Linux archives, runs as user `65532`, and is
[tested](../packaging/smoke_image.py) on both architectures before it is
published with signed build provenance. `latest` moves only after the GitHub
Release is out.

To build it yourself with the pinned [Dockerfile](../Dockerfile):

```sh
docker build -t azbus:local .
docker run --rm -p 127.0.0.1:10040:10040 -p 127.0.0.1:10041:10041 -p 127.0.0.1:10042:10042 azbus:local \
  serve --bind 0.0.0.0 --in-memory --queue orders
```

With a read-only root (`--read-only`), `--in-memory` needs writable ephemeral
`/tmp` for the generated private admin token. Use
`--tmpfs /tmp:rw,noexec,nosuid,nodev,size=16m,mode=1777`, or mount a private
token file readable by user `65532` and point `AZBUS_ADMIN_TOKEN_FILE` at it.
The in-container `azbus status --ready` probe does not need the token.

## Cutting a release

1. Add a curated `## [X.Y.Z] - YYYY-MM-DD` section to [CHANGELOG.md](../CHANGELOG.md).
2. Preview the commit you will tag: **Actions -> Release -> Run workflow**. It runs all checks, builds the 6 archives and the image, tests them, verifies the SPDX SBOM and `SHA256SUMS`, and generates `azbus.rb`. Nothing is published. If a job fails, choose **Re-run failed jobs**. After **Re-run all jobs** it's unclear which files were tested, so a tag refuses them.
3. Push tag `vX.Y.Z` on exactly that commit. [release.yml](../.github/workflows/release.yml) publishes the preview's files and image in a few minutes and needs no Mac. It stops if that commit has no passed preview, if the preview's files have expired (after 90 days) or if the version is already released. The release page links to the preview, because the signed provenance names the tag's run, which only fetched the files.
4. When that Release run has finished, publish `azbus-amqp` and then `azbus` from the tag:
   `gh workflow run publish-crates.yml --ref vX.Y.Z -f dry_run=false`. The workflow stops unless the
   tag is on `main` and its own Release run succeeded. A dry run can start from any branch.
   It signs in with [crates.io Trusted Publishing](https://crates.io/docs/trusted-publishing) (`auth_mode: oidc`, the default).
   Both crates trust repository `monk-eee/azbus`, workflow `publish-crates.yml` and environment `release`;
   no registry token is stored. `auth_mode: bootstrap_token` is only for creating a new crate: add a short-lived
   `CARGO_REGISTRY_TOKEN` to the `release` environment, publish, register Trusted Publishing for the crate, then
   delete the secret and revoke the token.
5. The release workflow doesn't update Homebrew. Open a pull request on
   [monk-eee/homebrew-tap](https://github.com/monk-eee/homebrew-tap) that replaces `Formula/azbus.rb` with the
   release's `azbus.rb` asset, and check that every URL names the new tag and every digest matches its `SHA256SUMS`.
6. If the docs pin a download, tag or image version, move them to the new release. [`scripts/audit-docs.py`](../scripts/audit-docs.py) fails if they pin more than one Azbus release, or one older than the two newest CHANGELOG sections. It also checks each `azuniverse-*` version the docs name against the pins in [Cargo.toml](../Cargo.toml).

To test only the container image, on Linux runners, start the Release workflow with `image_only`. Such a run doesn't count as a preview for a tag.
