"""Tests for Azbus release packaging and Homebrew formula generation."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tarfile
import tempfile
import tomllib
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
import homebrew
import release


class PackagingTests(unittest.TestCase):
    def test_workspace_version_matches_manifest_and_tag(self) -> None:
        ver = release.version()
        self.assertEqual(release.version(tag=f"v{ver}"), ver)
        with self.assertRaises(ValueError):
            release.version(tag="v999.0.0")

    def test_archive_and_checksum_and_homebrew_roundtrip(self) -> None:
        ver = release.version()
        with tempfile.TemporaryDirectory() as tmp:
            dist = Path(tmp) / "dist"
            fake_bin = Path(tmp) / "azbus-bin"
            fake_bin.write_bytes(b"#!/bin/sh\necho azbus\n")

            for target in release.TARGETS:
                archive = release.make_archive(fake_bin, target, ver, dist)
                if target.endswith("-windows-msvc"):
                    with zipfile.ZipFile(archive) as zf:
                        self.assertEqual(
                            set(zf.namelist()), {"azbus.exe", "LICENSE-MIT", "LICENSE-APACHE"}
                        )
                else:
                    with tarfile.open(archive, "r:gz") as tf:
                        self.assertEqual(
                            set(tf.getnames()), {"azbus", "LICENSE-MIT", "LICENSE-APACHE"}
                        )

            (dist / f"azbus-{ver}-src.tar.gz").write_bytes(b"src")
            (dist / "LICENSE-MIT").write_bytes((release.ROOT / "LICENSE-MIT").read_bytes())
            (dist / "LICENSE-APACHE").write_bytes((release.ROOT / "LICENSE-APACHE").read_bytes())

            with (release.ROOT / "Cargo.lock").open("rb") as lockfile:
                locked = [
                    p
                    for p in tomllib.load(lockfile).get("package", [])
                    if p.get("source", "").startswith("registry+")
                ]
            sbom = {
                "spdxVersion": "SPDX-2.3",
                "SPDXID": "SPDXRef-DOCUMENT",
                "packages": [
                    {
                        "name": p["name"],
                        "versionInfo": p["version"],
                        "externalRefs": [
                            {
                                "referenceType": "purl",
                                "referenceLocator": f"pkg:cargo/{p['name']}@{p['version']}",
                            }
                        ],
                    }
                    for p in locked
                ],
            }
            (dist / f"azbus-{ver}-cargo.spdx.json").write_text(
                json.dumps(sbom), encoding="utf-8"
            )

            sums = release.write_checksums(ver, dist)
            parsed = homebrew.parse_checksums(sums)
            formula = homebrew.render_formula(ver, parsed, "monk-eee/azbus")
            self.assertIn("class Azbus < Formula", formula)
            self.assertNotIn("  version ", formula)
            self.assertIn('bin.install "azbus"', formula)
            self.assertIn('license any_of: ["MIT", "Apache-2.0"]', formula)
            self.assertIn(f"azbus-{ver}-aarch64-apple-darwin.tar.gz", formula)
            self.assertIn(f"azbus-{ver}-x86_64-unknown-linux-gnu.tar.gz", formula)


if __name__ == "__main__":
    unittest.main()
