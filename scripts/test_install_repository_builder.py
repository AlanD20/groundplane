import hashlib
from pathlib import Path
import tempfile
import unittest

import install_repository_builder as installer


class RepositoryBuilderInstallTest(unittest.TestCase):
    def test_existing_mapping_must_match_exactly_and_exclude_other_accounts(self):
        start, count = installer.START, installer.COUNT
        account = installer.ACCOUNT
        self.assertTrue(installer.subordinate_entry(f"{account}:{start}:{count}\n", 710))
        self.assertTrue(installer.subordinate_entry(f"000710:{start}:{count}\n", 710))
        self.assertFalse(installer.subordinate_entry(f"runner:300000:{count}\n", 710))
        for content in (
            f"runner:{start-1}:2\n",
            f"runner:{start+count-1}:2\n",
            f"{account}:{start}:{count-1}\n",
            f"{account}:{start}:{count}\n710:{start}:{count}\n",
            "runner:malformed:65536\n",
        ):
            with self.subTest(content=content), self.assertRaises(ValueError):
                installer.subordinate_entry(content, 710)

    def test_offline_archive_requires_pinned_bytes(self):
        scratch = Path(__file__).resolve().parents[1] / ".tmp"
        scratch.mkdir(exist_ok=True)
        name = "test-release.tar.gz"
        asset_url = f"https://github.com/download/{name}"
        payload = b"pinned release bytes"
        checksum = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory(dir=scratch) as root:
            incoming, stage = Path(root) / "incoming", Path(root) / "stage"
            for directory in incoming, stage:
                directory.mkdir()
            (incoming / name).write_bytes(payload)
            archive = installer.stage_archive(stage, incoming, asset_url, checksum)
            self.assertEqual(archive.read_bytes(), payload)
            archive.unlink()
            (incoming / name).write_bytes(payload + b" altered")
            with self.assertRaisesRegex(ValueError, "pinned SHA-256"):
                installer.stage_archive(stage, incoming, asset_url, checksum)


if __name__ == "__main__":
    unittest.main()
