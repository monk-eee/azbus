"""Check which preview files a tag may publish. Uses no network."""

import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).parent))
import preview

REPO = "monk-eee/azproduct"
COMMIT = "a" * 40


class PreviewTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name, "dist")
        self.image = Path(directory.name, "azproduct.oci.tar")
        self.files = {f"azproduct-1.2.3-{suffix}": suffix.encode() for suffix in preview.ARCHIVES}
        self.files["LICENSE-MIT"] = b"license"
        self.files["SHA256SUMS"] = "".join(
            f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in self.files.items()
        ).encode()
        self.files["azproduct.rb"] = b"formula"
        self.preview = {
            "id": 7,
            "html_url": "https://example.invalid/runs/7",
            "path": preview.WORKFLOW,
            "event": "workflow_dispatch",
            "status": "completed",
            "conclusion": "success",
            "head_sha": COMMIT,
            "head_repository": {"full_name": REPO},
            "created_at": "2026-01-02T00:00:00Z",
        }
        self.partial = []
        self.uploads = {preview.BUNDLE: 1, preview.IMAGE: 1}
        # What GitHub says about each upload beyond its real digest.
        self.changes = {preview.BUNDLE: {}, preview.IMAGE: {}}

    def fetch(self, version="1.2.3", unlisted=("azproduct.rb",)):
        packed = {}
        for name, files in ((preview.BUNDLE, self.files), (preview.IMAGE, {self.image.name: b"image"})):
            data = io.BytesIO()
            with zipfile.ZipFile(data, "w") as archive:
                for file, content in files.items():
                    archive.writestr(file, content)
            packed[name] = data.getvalue()

        def api(path):
            for number, (name, data) in enumerate(packed.items()):
                if path.endswith(f"/artifacts/{number}/zip"):
                    return data
                if f"/runs/7/artifacts?name={name}&" in path:
                    digest = "sha256:" + hashlib.sha256(data).hexdigest()
                    item = {"id": number, "name": name, "digest": digest, "expired": False}
                    item |= self.changes[name]
                    return json.dumps({"artifacts": [item] * self.uploads[name]}).encode()
            if "/artifacts?name=" in path:
                return b'{"artifacts": []}'
            self.assertIn(f"head_sha={COMMIT}", path)
            return json.dumps({"workflow_runs": [*self.partial, self.preview]}).encode()

        return preview.fetch(api, REPO, COMMIT, version, self.output, self.image, set(unlisted))

    def refuse(self, message, **arguments):
        with self.assertRaisesRegex(ValueError, message):
            self.fetch(**arguments)
        self.assertFalse(self.output.exists() or self.image.exists(), "nothing may be left to publish")

    def test_returns_the_tested_files_unchanged(self):
        self.assertEqual(self.fetch(), self.preview["html_url"])
        self.assertEqual({p.name: p.read_bytes() for p in self.output.iterdir()}, self.files)
        self.assertEqual(self.image.read_bytes(), b"image")

    def test_skips_a_newer_preview_without_release_files(self):
        newer = {"id": 8, "html_url": "https://example.invalid/runs/8", "created_at": "2026-01-03T00:00:00Z"}
        self.partial = [{**self.preview, **newer}]
        self.assertEqual(self.fetch(), self.preview["html_url"])
        self.preview = {**self.preview, "conclusion": "failure"}
        self.output, self.image = self.output.with_name("two"), self.image.with_name("two.tar")
        self.refuse("runs/8 has no release-preview files")

    def test_refuses_two_uploads_because_either_may_be_the_tested_one(self):
        for name in self.uploads:
            with self.subTest(name):
                self.uploads[name] = 2
                self.refuse(f"2 uploads of {name}, .* Run a new preview")
                self.uploads[name] = 1

    def test_refuses_every_other_run(self):
        good = self.preview
        for key, value in {
            "path": ".github/workflows/ci.yml",
            "event": "pull_request",
            "status": "in_progress",
            "conclusion": "failure",
            "head_sha": "b" * 40,
            "head_repository": {"full_name": "someone/azproduct"},
        }.items():
            with self.subTest(key):
                self.preview = {**good, key: value}
                self.refuse("no passed preview")

    def test_refuses_expired_or_replaced_uploads(self):
        for name in self.changes:
            with self.subTest(name):
                self.changes[name] = {"expired": True, "expires_at": "2027-01-01"}
                self.refuse(f"{name} files of preview .* expired on 2027-01-01. Run a new preview")
                self.changes[name] = {"digest": "sha256:" + "0" * 64}
                self.refuse(f"{name} doesn't match the digest")
                self.changes[name] = {}

    def test_refuses_an_incomplete_or_altered_release(self):
        self.refuse("not a complete 1.2.4 release", version="1.2.4")
        self.refuse("SHA256SUMS differ", unlisted=())
        archive = f"azproduct-1.2.3-{preview.ARCHIVES[3]}"
        good = dict(self.files)
        for message, change in {
            "Missing: .*aarch64-apple-darwin": {archive: None},
            "don't match SHA256SUMS: .*aarch64-apple-darwin": {archive: b"altered"},
            "SHA256SUMS differ": {"extra.exe": b"extra"},
            "unexpected line": {"SHA256SUMS": good["SHA256SUMS"] + b"0" * 64 + b"  ../outside\n"},
        }.items():
            with self.subTest(message):
                merged = {**good, **change}
                self.files = {name: data for name, data in merged.items() if data is not None}
                self.refuse(message)


if __name__ == "__main__":
    unittest.main()
