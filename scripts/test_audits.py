# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Behavior regressions for the portable repository audits."""

from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parent


def load(name: str):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), SCRIPTS / f"{name}.py")
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load audit script {name}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


DOCS = load("audit-docs")
SIZES = load("audit-file-size")
PACKAGES = load("audit-packages")
RELEASE_NOTES = load("extract-release-notes")


class FixtureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.root = Path(self.folder.name)

    def write(self, relative: str, text: str) -> None:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def run_script(self, name: str, *args: str) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env.pop("AUDIT_BASE", None)
        return subprocess.run(
            [sys.executable, str(SCRIPTS / name), "--root", str(self.root), *args],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )


class DocsTests(FixtureTests):
    def setUp(self) -> None:
        super().setUp()
        self.write("README.md", "# Intro\n\n[Decision](docs/adr.d/0001-first.md#context)\n")
        self.write(
            "docs/adr.d/README.md",
            "# ADRs\n\n| Record | Status |\n| --- | --- |\n"
            "| [First](0001-first.md) | Proposed |\n",
        )
        self.write(
            "docs/adr.d/0001-first.md",
            "# ADR-0001\n\n- **Status:** Proposed\n\n## Context\n",
        )

    def assert_error(self, fragment: str) -> None:
        errors = DOCS.audit(self.root)
        self.assertTrue(any(fragment in error for error in errors), errors)

    def test_valid_docs_and_cli(self) -> None:
        self.assertEqual(DOCS.audit(self.root), [])
        result = self.run_script("audit-docs.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("docs ok", result.stdout)

    def test_missing_target_and_wrong_case_fail(self) -> None:
        for target in ("missing.md", "readme.md"):
            with self.subTest(target=target):
                self.write("BROKEN.md", f"[bad]({target})\n")
                self.assert_error(f"broken link {target}")
        result = self.run_script("audit-docs.py")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("broken link", result.stderr)

    def test_anchors_and_duplicate_headings(self) -> None:
        self.write(
            "README.md",
            "# One\n\n## Same\n\n## Same\n\n"
            "[first](#same)\n[second](#same-1)\n[bad](#same-2)\n",
        )
        errors = DOCS.audit(self.root)
        self.assertEqual(len(errors), 1, errors)
        self.assertIn("missing anchor #same-2", errors[0])

    def test_fenced_and_inline_code_are_not_links(self) -> None:
        self.write(
            "README.md",
            "# Intro\n`[inline](missing.md)`\n\n"
            "````text\n[fenced](missing.md)\n`````\n"
            "[real](docs/adr.d/README.md)\n",
        )
        self.assertEqual(DOCS.audit(self.root), [])

    def test_encoded_paths_reference_links_and_external_urls(self) -> None:
        self.write("docs/a file.md", "# A heading\n")
        self.write(
            "README.md",
            "[space](docs/a%20file.md#a-heading)\n"
            "[reference][guide]\n[guide]: <docs/a%20file.md#a-heading>\n"
            "[external](https://example.invalid/not-checked)\n",
        )
        self.assertEqual(DOCS.audit(self.root), [])

    def test_links_outside_repository_fail(self) -> None:
        self.write("README.md", "[outside](../outside.md)\n")
        self.assert_error("broken link ../outside.md")

    def test_missing_index_and_unindexed_record_fail(self) -> None:
        (self.root / "docs" / "adr.d" / "README.md").unlink()
        self.assert_error("missing ADR index")
        self.write("docs/adr.d/README.md", "# ADRs\n")
        self.assert_error("not indexed")

    def test_adr_number_collision_and_gap_fail(self) -> None:
        self.write("docs/adr.d/0001-duplicate.md", "# Duplicate\n")
        self.write("docs/adr.d/0003-gap.md", "# Gap\n")
        self.assert_error("duplicate ADR number 0001")
        self.assert_error("ADR number 0002 is missing")

    def test_missing_invalid_and_mismatched_statuses_fail(self) -> None:
        for status, fragment in (
            ("", "expected exactly one"),
            ("- **Status:** Done\n", "unknown status"),
            ("- **Status:** Accepted\n", "index status does not match"),
        ):
            with self.subTest(status=status):
                self.write("docs/adr.d/0001-first.md", f"# ADR\n{status}\n## Context\n")
                self.assert_error(fragment)

    def test_superseding_self_or_missing_record_fails(self) -> None:
        for number in ("0001", "0999"):
            with self.subTest(number=number):
                self.write(
                    "docs/adr.d/0001-first.md",
                    f"# ADR\n- **Status:** Superseded by ADR-{number}\n## Context\n",
                )
                self.assert_error(f"invalid superseding ADR-{number}")

    def test_valid_superseded_status_passes(self) -> None:
        self.write(
            "docs/adr.d/0001-first.md",
            "# ADR\n- **Status:** Superseded by ADR-0002\n## Context\n",
        )
        self.write("docs/adr.d/0002-second.md", "# ADR\n- **Status:** Accepted\n")
        self.write(
            "docs/adr.d/README.md",
            "| [First](0001-first.md) | Superseded by ADR-0002 |\n"
            "| [Second](0002-second.md) | Accepted |\n",
        )
        self.assertEqual(DOCS.audit(self.root), [])

    def write_release_fixture(self) -> None:
        self.write(
            "Cargo.toml",
            '[workspace.package]\nversion = "0.3.0"\n\n[workspace.dependencies]\n'
            'azuniverse-store = "=0.4.1"\nazuniverse-tls = { version = "=0.4.1" }\n',
        )
        self.write("CHANGELOG.md", "## [Unreleased]\n## [0.3.0]\n## [0.2.0]\n## [0.1.0]\n")

    def test_release_and_platform_pins_match_manifest(self) -> None:
        self.write_release_fixture()
        self.write(
            "docs/install.md",
            "```sh\ncurl -LO https://github.com/monk-eee/azbus/releases/download/v0.2.0/"
            "azbus-0.2.0-x86_64-unknown-linux-gnu.tar.gz\n```\n"
            "Pinned to `azuniverse-*` `=0.4.1`; `azuniverse-tls` (`=0.4.1`).\n",
        )
        self.write("CHANGELOG.md", "## [0.3.0]\n## [0.2.0]\nShipped azbus-0.0.1-x86_64-linux.\n")
        self.assertEqual(DOCS.audit(self.root), [])

    def test_platform_dependency_must_be_an_exact_pin(self) -> None:
        self.write_release_fixture()
        manifest = self.root / "Cargo.toml"
        self.write("Cargo.toml", manifest.read_text(encoding="utf-8").replace('"=0.4.1"', '"0.4.1"'))
        self.assert_error("Cargo.toml: azuniverse-store must pin an exact release")

    def test_stale_mixed_and_unreleased_pins_fail(self) -> None:
        self.write_release_fixture()
        for text, fragment in (
            ("ghcr.io/monk-eee/azbus:0.1.0\n", "newest releases are 0.3.0, 0.2.0"),
            ("ghcr.io/monk-eee/azbus:0.3.0\ngithub.com/monk-eee/azbus/releases/tag/v0.2.0\n",
             "more than one Azbus release"),
            ("`azuniverse-store` (`=0.3.9`)\n", "says azuniverse-store =0.3.9, but Cargo.toml pins 0.4.1"),
            ("`azuniverse-events` `=0.4.1`\n", "but Cargo.toml pins no pin"),
        ):
            with self.subTest(text=text):
                self.write("docs/install.md", text)
                self.assert_error(fragment)
        self.write("Cargo.toml", '[workspace.package]\nversion = "0.2.0"\n')
        self.write("docs/install.md", "ghcr.io/monk-eee/azbus:0.3.0\n")
        self.assert_error("newer than Cargo.toml's 0.2.0")

    def test_conformance_counts_match_manifest_and_report(self) -> None:
        operations = [{"state": "exact"}, {"state": "compatible"}, {"state": "compatible"}]
        self.write(
            "crates/azbus/conformance/servicebus.json",
            json.dumps({"operations": operations}),
        )
        claim = "rates 3 operations: 1 `exact`, 2 `compatible`, 0 `known-difference` and 0 `unsupported`"
        self.write("README.md", f"# Intro\n{claim}\n")
        self.write(
            "tests/differential/evidence/differential-report.json",
            json.dumps({"summary": {"total": 2, "exact": 2, "mismatch": 0}}),
        )
        self.write("tests/differential/README.md", "**2/2 `exact`, 0 mismatch**\n")
        self.assertEqual(DOCS.audit(self.root), [])
        self.write("README.md", f"# Intro\n{claim.replace('1 `exact`', '3 `exact`')}\n")
        self.assert_error("but the manifest records 3 operations (1 exact, 2 compatible")
        self.write("README.md", "# Intro\n")
        self.assert_error("no longer states the conformance counts")
        self.write("tests/differential/README.md", "**12/12 `exact`, 0 mismatch**\n")
        self.assert_error("differential summary does not match")


class SizeTests(FixtureTests):
    def test_exact_watch_and_hard_thresholds(self) -> None:
        for count in (999, 1000, 1999, 2000):
            with self.subTest(lines=count):
                self.write("src/example.rs", "// line\n" * count)
                notes, errors = SIZES.audit(self.root)
                self.assertEqual(bool(errors), count >= 2000, errors)
                self.assertEqual(
                    any(note.startswith("watch:") for note in notes),
                    1000 <= count < 2000,
                    notes,
                )

    def test_environment_build_outputs_and_non_source_are_excluded(self) -> None:
        for relative in (
            ".venv/lib/package.py", "target/generated.rs",
            "node_modules/package/index.js", "docs/spec.md",
        ):
            self.write(relative, "line\n" * 2500)
        _, errors = SIZES.audit(self.root)
        self.assertEqual(errors, [])

    def test_final_line_without_newline_counts(self) -> None:
        self.write("source.py", "pass\n" * 1999 + "pass")
        result = self.run_script("audit-file-size.py")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("2000 lines", result.stderr)

    def test_snapshot_cli_explains_missing_growth_comparison(self) -> None:
        result = self.run_script("audit-file-size.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("growth not evaluated", result.stdout)

    def test_invalid_base_and_missing_root_fail_explicitly(self) -> None:
        result = self.run_script("audit-file-size.py", "--base", "missing-ref")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Git baseline command failed", result.stderr)
        with self.assertRaisesRegex(ValueError, "root is not a directory"):
            SIZES.audit(self.root / "missing")

    def test_growth_against_real_git_base(self) -> None:
        self.write("src/large.rs", "// line\n" * 1000)
        for args in (
            ("init", "--quiet"),
            ("add", "."),
            ("-c", "user.name=Audit Test", "-c", "user.email=audit@example.invalid",
             "-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "baseline"),
        ):
            SIZES.git(self.root, *args)
        self.write("src/large.rs", "// line\n" * 1001)
        notes, errors = SIZES.audit(self.root, "HEAD")
        self.assertEqual(errors, [])
        self.assertTrue(any("1000 -> 1001 (+1 lines" in note for note in notes), notes)
        self.write("src/large.rs", "// line\n" * 1000)
        notes, _ = SIZES.audit(self.root, "HEAD")
        self.assertFalse(any(note.startswith("growth:") for note in notes), notes)


class PackageTests(FixtureTests):
    member = "crates/example"
    package = (
        '[package]\ndescription = "Example"\nlicense.workspace = true\n'
        'repository.workspace = true\nreadme = "README.md"\n'
    )

    def setUp(self) -> None:
        super().setUp()
        self.write(
            "Cargo.toml",
            '[workspace]\nmembers = ["crates/example"]\n[workspace.package]\n'
            'license = "MIT OR Apache-2.0"\nrepository = "https://example.invalid/repo"\n'
            '[workspace.dependencies]\nexample = { path = "crates/example" }\n',
        )
        self.write(f"{self.member}/Cargo.toml", self.package)
        self.write(f"{self.member}/README.md", "# Example\n")
        for name in ("LICENSE-MIT", "LICENSE-APACHE"):
            self.write(name, f"{name}\n")
            self.write(f"{self.member}/{name}", f"{name}\n")

    def assert_package_error(self, fragment: str) -> None:
        errors = PACKAGES.audit(self.root)
        self.assertTrue(any(f"{self.member}: {fragment}" in error for error in errors), errors)

    def test_valid_package_and_cargo_readme_default(self) -> None:
        result = self.run_script("audit-packages.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.write(
            f"{self.member}/Cargo.toml",
            self.package.replace('readme = "README.md"\n', "")
            + '[dependencies]\nexample = { path = "../example", version = "=0.1.0" }\n',
        )
        self.assertEqual(PACKAGES.audit(self.root), [])

    def test_missing_and_drifted_licenses_fail(self) -> None:
        (self.root / self.member / "LICENSE-MIT").unlink()
        self.write(f"{self.member}/LICENSE-APACHE", "Different text\n")
        result = self.run_script("audit-packages.py")
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"{self.member}: missing LICENSE-MIT", result.stderr)
        self.assertIn(f"{self.member}: LICENSE-APACHE differs from repository root", result.stderr)

    def test_symlink_with_matching_license_still_fails(self) -> None:
        path = self.root / self.member / "LICENSE-MIT"
        path.unlink()
        try:
            path.symlink_to(self.root / "LICENSE-MIT")
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"cannot create fixture symlink: {error}")
        self.assert_package_error("LICENSE-MIT must be a regular file")

    def test_missing_empty_and_inherited_readme_fail(self) -> None:
        (self.root / self.member / "README.md").unlink()
        self.assert_package_error("missing README.md")
        self.write(f"{self.member}/README.md", "\n")
        self.assert_package_error("README.md is empty")
        self.write(f"{self.member}/README.md", "# Example\n")
        self.write(
            f"{self.member}/Cargo.toml",
            self.package.replace('readme = "README.md"', "readme.workspace = true"),
        )
        self.assert_package_error("package.readme must use the crate-local")

    def test_missing_or_invalid_metadata_fails(self) -> None:
        self.write(
            f"{self.member}/Cargo.toml",
            '[package]\ndescription = " "\nlicense = "MIT"\n',
        )
        for fragment in ("package.description", "package.license", "package.repository"):
            with self.subTest(field=fragment):
                self.assert_package_error(fragment)

    def test_bare_path_dependencies_fail_in_each_scope(self) -> None:
        self.write(
            f"{self.member}/Cargo.toml",
            self.package + '[dependencies]\nexample.workspace = true\n'
            '[build-dependencies]\nhelper = { path = "../helper", version = "" }\n'
            '[target."cfg(unix)".dev-dependencies]\nfixture = { path = "../fixture" }\n',
        )
        for dependency in (
            "dependencies.example", "build-dependencies.helper",
            "target.cfg(unix).dev-dependencies.fixture",
        ):
            with self.subTest(dependency=dependency):
                self.assert_package_error(f"{dependency} path dependency needs a version")


class ReleaseNotesTests(FixtureTests):
    def test_extracts_bracketed_and_bare_version_sections(self) -> None:
        self.write(
            "CHANGELOG.md",
            "# Changelog\n\n## Unreleased\n\n- Upcoming\n\n"
            "## [0.2.0] - 2026-12-08\n\n- Second release\n\n"
            "## 0.1.0\n\n- First release\n",
        )
        self.assertEqual(RELEASE_NOTES.extract_notes((self.root / "CHANGELOG.md").read_text(encoding="utf-8"), "v0.2.0"), "- Second release\n")
        output = self.root / "out" / "notes.md"
        result = self.run_script("extract-release-notes.py", "--version", "0.1.0", "--output", str(output))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output.read_text(encoding="utf-8"), "- First release\n")

    def test_rejects_missing_and_empty_sections(self) -> None:
        self.write("CHANGELOG.md", "# Changelog\n\n## Unreleased\n\n## [0.1.0] - 2026-12-07\n\n\n## [0.0.1]\n\n- Old\n")
        for version, fragment in (("0.9.9", "no section"), ("0.1.0", "is empty")):
            with self.subTest(version=version):
                result = self.run_script("extract-release-notes.py", "--version", version)
                self.assertEqual(result.returncode, 1)
                self.assertIn(fragment, result.stderr)


if __name__ == "__main__":
    unittest.main()
