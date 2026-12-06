"""Archive integrity checks which run without a MariaDB server or a managed gateway."""
import json
from pathlib import Path
import tempfile
import unittest

from probe_innodb_managed import capture, digests, import_archive


class ArchiveIntegrity(unittest.TestCase):
    def test_missing_or_changed_inputs_produce_no_import(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first, second = "probe-bin.000001", "probe-bin.000002"
            checkpoint = root / "checkpoint"
            checkpoint.mkdir()
            (checkpoint / "CURRENT").write_bytes(b"inventory test")
            for name in (first, second):
                (root / name).write_bytes(b"inventory test")
            archive = root / "archive"
            output = root / "import.json"
            capture(archive, root, {"snapshot_cut": [first, 32], "rotated_commit": [second, 64]},
                    checkpoint)
            manifest = json.loads((archive / "sha256.json").read_text())
            self.assertEqual(set(manifest), {first, second, "sql-and-receipts.json",
                                             "stage/accounts/db/CURRENT"})
            self.assertEqual(manifest, digests(archive))
            for name, remove in [(second, True), (first, False),
                                 ("sql-and-receipts.json", False), ("stage/accounts/db/CURRENT", False)]:
                with self.subTest(file=name):
                    path = archive / name
                    original = path.read_bytes()
                    if remove:
                        path.unlink()
                    else:
                        path.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
                    with self.assertRaisesRegex(ValueError, "inventory or SHA-256 mismatch"):
                        import_archive(archive, output, root / "no-database-tools")
                    self.assertFalse(output.exists())
                    path.write_bytes(original)
            self.assertEqual(manifest, digests(archive))


if __name__ == "__main__":
    unittest.main()
