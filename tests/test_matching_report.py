import csv
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from matching_report import run_fixture


FIXTURE = Path(__file__).parent / "fixtures" / "matching_cases.json"


class MatchingReportTests(unittest.TestCase):
    def test_reports_current_decisions_and_policy_disagreement(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture_path = Path(directory) / "fixture.json"
            fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
            for job in fixture["jobs"]:
                job["is_easy_apply"] = True
                job["posted_at"] = datetime.now(timezone.utc).isoformat()
            fixture_path.write_text(json.dumps(fixture), encoding="utf-8")
            output_path = Path(directory) / "report.csv"
            rows = run_fixture(fixture_path, output_path)
            self.assertEqual(len(rows), 5)
            self.assertEqual(sum(not row["agrees"] for row in rows), 0)
            self.assertEqual(rows[1]["reason"], "role")
            self.assertEqual(rows[2]["reason"], "location")
            self.assertEqual(rows[3]["reason"], "experience")
            self.assertEqual(rows[4]["reason"], "experience")
            with output_path.open(newline="", encoding="utf-8") as handle:
                self.assertEqual(len(list(csv.DictReader(handle))), 5)

    def test_report_does_not_import_database(self):
        import sys

        self.assertNotIn("database", sys.modules)


if __name__ == "__main__":
    unittest.main()
