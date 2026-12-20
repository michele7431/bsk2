import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("prepare_image_albums.py")


class AlbumAllocationTests(unittest.TestCase):
    def run_allocator(self, root):
        env = os.environ.copy()
        env.update({"START_ROW": "2", "BATCH_SIZE": "2", "BATCH_COUNT": "1"})
        subprocess.run([sys.executable, str(SCRIPT)], cwd=root, env=env, check=True,
                       capture_output=True, text=True)

    def fixture(self, root):
        db = {
            "schemaVersion": 1,
            "tables": {
                "Credentials": {
                    "headers": ["BSKY_HANDLE", "ACCOUNT_STATUS"],
                    "rows": [["alpha.bsky.social", "Active"],
                             ["beta.bsky.social", "Active"],
                             ["gamma.bsky.social", "Active"]]
                },
                "Images": {
                    "headers": ["File Name", "Caption", "Folder", "Hashtags"],
                    "rows": [
                        ["a1.jpg", "Album A", "creator/album-a", "#a"],
                        ["a2.jpg", "Album A", "creator/album-a", "#a"],
                        ["b1.jpg", "Album B", "creator/album-b", "#b"],
                        ["c1.jpg", "Album C", "creator/album-c", "#c"]
                    ]
                }
            }
        }
        (root / "database.json").write_text(json.dumps(db), encoding="utf-8")

    def test_albums_are_exclusive_and_wait_for_selected_account_range(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.fixture(root)
            self.run_allocator(root)
            db = json.loads((root / "database.json").read_text(encoding="utf-8"))
            table = db["tables"]["Images"]
            h = {name.casefold(): i for i, name in enumerate(table["headers"])}
            rows = table["rows"]
            self.assertEqual(rows[0][h["assigned to"]], "beta.bsky.social")
            self.assertEqual(rows[1][h["assigned to"]], "beta.bsky.social")
            self.assertEqual(rows[2][h["assigned to"]], "gamma.bsky.social")
            self.assertEqual(rows[3][h["assigned to"]], "")

            # Once beta finishes album A, it can receive the next unassigned album.
            for row in rows[:2]:
                row[h["status"]] = "posted"
            (root / "database.json").write_text(json.dumps(db), encoding="utf-8")
            self.run_allocator(root)
            db = json.loads((root / "database.json").read_text(encoding="utf-8"))
            rows = db["tables"]["Images"]["rows"]
            self.assertEqual(rows[0][h["album status"]], "Completed")
            self.assertEqual(rows[3][h["assigned to"]], "beta.bsky.social")
            self.assertEqual(rows[2][h["assigned to"]], "gamma.bsky.social")


if __name__ == "__main__":
    unittest.main()
