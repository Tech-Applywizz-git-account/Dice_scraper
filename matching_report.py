"""Offline baseline report for the current client filter.

This command accepts only synthetic fixture input and never opens a database.
"""

import argparse
import csv
import json
from pathlib import Path
from types import SimpleNamespace

from filtering import filter_jobs_for_client


def make_job(row):
    location = SimpleNamespace(city=row.get("city"), state=row.get("state"), country="USA")
    location.display_location = lambda: f"{location.city}, {location.state}, USA"
    return SimpleNamespace(
        job_url=row["url"], title=row["title"], company_name=row.get("company"),
        location=location, experience=row.get("experience"),
        employment_type=row.get("employment_type"), description="", is_remote=False,
        is_easy_apply=row.get("is_easy_apply"), posted_at=row.get("posted_at"), job_type=[],
    )


def run_fixture(input_path, output_path):
    data = json.loads(Path(input_path).read_text(encoding="utf-8"))
    jobs = [make_job(row) for row in data["jobs"]]
    reasons = {}
    accepted = {job.job_url for job in filter_jobs_for_client(jobs, data["client"], reasons)}
    output = []
    for row in data["jobs"]:
        actual = "accept" if row["url"] in accepted else "reject"
        output.append({
            "url": row["url"], "title": row["title"], "expected": row["expected"],
            "actual": actual, "agrees": actual == row["expected"],
            "reason": reasons.get(row["url"], "missing_url"),
        })
    with Path(output_path).open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(output[0]))
        writer.writeheader()
        writer.writerows(output)
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compare synthetic jobs with the current filter")
    parser.add_argument("--fixture", default="tests/fixtures/matching_cases.json")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    rows = run_fixture(args.fixture, args.output)
    print(f"Wrote {len(rows)} synthetic decisions; {sum(not r['agrees'] for r in rows)} disagree")
