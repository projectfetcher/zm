"""Exercise the publication tracker without startup, HTTP or site access."""
import ast
from pathlib import Path
import unittest


def load(rows):
    tree = ast.parse(Path(__file__).with_name("zm.py").read_text(encoding="utf-8"))
    names = {"tracker_blocks", "tracker_load", "tracker_load_fingerprints"}
    tree.body = [x for x in tree.body if isinstance(x, ast.FunctionDef) and x.name in names]
    scope = {"_tracker_rows": lambda: rows}
    exec(compile(tree, "zm.py", "exec"), scope)
    return scope


class TrackerTests(unittest.TestCase):
    def test_retry_and_intentional_skips(self):
        statuses = ("posted|wp_id=42", "failed|no application route", "failed|duplicate|match",
                    "failed|expired", "read", "failed|wp post returned no id", "failed|timeout")
        rows = [{"Job ID": str(i), "Job URL": "url" + str(i), "Status": status,
                 "Fingerprint": "fp" + str(i)} for i, status in enumerate(statuses)]
        scope = load(rows)
        ids, urls = scope["tracker_load"]()
        self.assertEqual(ids, set("0123"))
        self.assertEqual(urls, {"url" + i for i in "0123"})
        exact, fuzzy = scope["tracker_load_fingerprints"]()
        self.assertEqual(exact, {"fp0"})
        self.assertEqual([x["fingerprint"] for x in fuzzy], ["fp0"])

    def test_failed_copy_cannot_undo_confirmed_post(self):
        records = [{"Status": status, "Job ID": "same", "Job URL": "role", "Fingerprint": "abc"}
                   for status in ("posted", "failed|timeout")]
        scope = load(records)
        self.assertEqual(scope["tracker_load"](), ({"same"}, {"role"}))
        self.assertEqual(scope["tracker_load_fingerprints"]()[0], {"abc"})
