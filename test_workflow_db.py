#!/usr/bin/env python3
"""Small offline regression test for the parallel snapshot merger."""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
import workflow_db
import poster_migrate


def dump(path, value):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value), encoding="utf-8")


def main():
    source = Path(__file__).with_name("bsky_poster.py").read_text(encoding="utf-8")
    generated = poster_migrate.migrate(source)
    assert 'status_normalized.startswith("CLAIMED_")' in generated
    assert 'status_normalized.startswith("UNCERTAIN")' in generated

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        base = {
            "schemaVersion": 1,
            "tables": {
                "Credentials": {"headers": ["Handle", "Status"],
                                "rows": [["alice", ""], ["bob", ""]]},
                "PostPlan": {"headers": ["File Name", "Status"],
                             "rows": [["a.jpg", ""], ["b.jpg", ""]]},
                "LinkPlan": {"headers": ["URL", "Caption", "Status"],
                             "rows": [["https://one.example", "one", ""],
                                      ["https://two.example", "two", ""]]},
                "Report": {"headers": ["Timestamp", "Handle"], "rows": []},
                "PostAnalytics": {"headers": ["Timestamp", "Handle"], "rows": []},
            },
        }
        dump(root / "database.json", base)
        (root / "sessions").mkdir(parents=True)
        (root / "sessions" / "shared.session.enc").write_bytes(b"starting-session")
        for number, handle, filename, row in (
            ("0001", "alice", "a.jpg", ["2026-12-16", "alice"]),
            ("0002", "bob", "b.jpg", ["2026-12-16", "bob"]),
        ):
            snapshot = json.loads(json.dumps(base))
            idx = 0 if handle == "alice" else 1
            snapshot["tables"]["Credentials"]["rows"][idx][1] = "Active"
            snapshot["tables"]["PostPlan"]["rows"][idx][1] = "POSTED"
            snapshot["tables"]["LinkPlan"]["rows"][idx][2] = "POSTED"
            snapshot["tables"]["LinkPlan"]["rows"][1 - idx][2] = "CLAIMED_RESERVED"
            snapshot["tables"]["Report"]["rows"].append(row)
            folder = root / "batch-results" / f"batch-{number}"
            dump(folder / "database.json", snapshot)
            dump(folder / "linkplan_allocations.json", {
                "LinkPlan": [idx + 2],
                "PostPlan": [idx + 2],
            })
            (folder / "sessions").mkdir(parents=True)
            (folder / "sessions" / f"{handle}.session.enc").write_bytes(handle.encode())
            # Every runner gets the same starting session. Only Alice's runner
            # changes it; Bob's unchanged copy must not trigger a conflict.
            (folder / "sessions" / "shared.session.enc").write_bytes(
                b"updated-session" if handle == "alice" else b"different-updated-session"
            )

        workflow_db.merge(root / "database.json", root / "batch-results", 2)
        merged = json.loads((root / "database.json").read_text(encoding="utf-8"))
        assert [r[1] for r in merged["tables"]["Credentials"]["rows"]] == ["Active", "Active"]
        assert [r[1] for r in merged["tables"]["PostPlan"]["rows"]] == ["POSTED", "POSTED"]
        assert [r[2] for r in merged["tables"]["LinkPlan"]["rows"]] == ["POSTED", "POSTED"]
        assert len(merged["tables"]["Report"]["rows"]) == 2
        # Batch sessions are deliberately ignored: parallel refresh tokens
        # cannot be safely merged or selected. Preserve the original base session.
        assert not (root / "sessions" / "alice.session.enc").exists()
        assert not (root / "sessions" / "bob.session.enc").exists()
        assert (root / "sessions" / "shared.session.enc").read_bytes() == b"starting-session"
        prep = root / "prep"
        (prep / "sessions").mkdir(parents=True)
        prep_db = {
            "schemaVersion": 1,
            "tables": {
                "Credentials": {"headers": ["BSKY_HANDLE"],
                                "rows": [["alice"], ["bob"]]},
                "LinkPlan": {"headers": ["URL", "Caption", "Status"],
                             "rows": [["https://one.example", "one", ""],
                                      ["https://two.example", "two", ""]]},
            },
        }
        dump(prep / "database.json", prep_db)
        (prep / "sessions" / "alice.session.enc").write_bytes(b"alice")
        (prep / "sessions" / "bob.session.enc").write_bytes(b"bob")
        env = os.environ.copy()
        env.update({"START_ROW": "1", "END_ROW": "2", "BATCH_SIZE": "1",
                    "MEGA_SESSION_DIR": "sessions"})
        helper = Path(__file__).with_name("prepare_parallel_batches.py")
        subprocess.run([sys.executable, str(helper)], cwd=prep, env=env, check=True)
        first = json.loads((prep / "batch-inputs" / "batch-input-0001" / "database.json").read_text())
        second = json.loads((prep / "batch-inputs" / "batch-input-0002" / "database.json").read_text())
        assert [r[2] for r in first["tables"]["LinkPlan"]["rows"]] == ["", "CLAIMED_RESERVED"]
        assert [r[2] for r in second["tables"]["LinkPlan"]["rows"]] == ["CLAIMED_RESERVED", ""]
        assert (prep / "batch-inputs" / "batch-input-0001" / "sessions" / "alice.session.enc").exists()
        assert not (prep / "batch-inputs" / "batch-input-0001" / "sessions" / "bob.session.enc").exists()
    print("Parallel database merge, base-session preservation, PostPlan reservation, and migration safeguards passed.")


if __name__ == "__main__":
    main()
