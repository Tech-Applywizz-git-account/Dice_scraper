"""Summarize the checkpointed, read-only active-client Dice run."""

import ast
import csv
import json
import re
from collections import Counter, defaultdict
from pathlib import Path


ROOT = Path("reports/full-active-dry-run")


def main():
    with (ROOT / "client_criteria.csv").open(encoding="utf-8", newline="") as handle:
        criteria = {row["applywizz_id"]: row for row in csv.DictReader(handle)}
    progress = {}
    with (ROOT / "clients.jsonl").open(encoding="utf-8") as handle:
        for line in handle:
            item = json.loads(line)
            progress[item["applywizz_id"]] = item
    with (ROOT / "matches.csv").open(encoding="utf-8", newline="") as handle:
        raw_matches = list(csv.DictReader(handle))
    matches = defaultdict(dict)
    for row in raw_matches:
        matches[row["applywizz_id"]][row["job_url"]] = row
    rejections = defaultdict(Counter)
    scraped = {}
    pattern = re.compile(r"Filter stats for (AWL-[^:]+): (\d+) input -> \d+ matched\. Rejections: (\{.*\})")
    with (ROOT / "run.log").open(encoding="utf-8", errors="replace") as handle:
        for line in handle:
            found = pattern.search(line)
            if found:
                client_id, count, reasons = found.groups()
                scraped[client_id] = int(count)
                rejections[client_id] = Counter(ast.literal_eval(reasons))
    rows = []
    for client_id, profile in criteria.items():
        result = progress.get(client_id, {})
        rows.append({
            "applywizz_id": client_id,
            "role": profile["role"],
            "us_locations": profile["preferred_us_locations"],
            "planned_searches": profile["search_count"],
            "status": result.get("status", "pending"),
            "input_jobs": scraped.get(client_id, ""),
            "matched_urls": len(matches[client_id]),
            "primary_rejections": json.dumps(rejections[client_id], sort_keys=True),
            "sponsorship_conflict": profile["sponsorship_conflict"],
        })
    with (ROOT / "client_results.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    complete = [row for row in rows if row["status"] == "complete"]
    eligible = [row for row in rows if row["us_locations"]]
    count = Counter(reason for client in rejections.values() for reason, n in client.items() for _ in range(n))
    contract_matches = sum("contract" in row["job_type"].lower() for row in raw_matches)
    report = [
        "# Full active-client Dice dry run",
        "",
        f"Active clients: {len(rows)}. Completed: {len(complete)}. Pending or error: {len(rows) - len(complete)}.",
        f"U.S.-eligible profiles: {len(eligible)}. Profiles without a U.S. preferred location: {len(rows) - len(eligible)}.",
        f"Planned role and location searches: {sum(int(row['planned_searches']) for row in rows)}.",
        f"Unique client and URL matches: {sum(len(group) for group in matches.values())}.",
        f"Clients with at least one match: {sum(bool(matches[row['applywizz_id']]) for row in rows)}.",
        f"Matched rows with a contract job type requiring W2 review: {contract_matches}.",
        f"Duplicate client and URL rows in the local CSV: {len(raw_matches) - sum(len(group) for group in matches.values())}.",
        f"Client sponsorship field conflicts: {sum(row['sponsorship_conflict'] == 'True' for row in rows)}.",
        "",
        "Primary rejection counts from completed worker filters:",
        "",
    ]
    report += [f"- {reason}: {n}" for reason, n in count.most_common()]
    report += [
        "",
        "The worker reports only the first failed rule per posting. Search results can repeat across role and location queries.",
        "",
        "See `client_results.csv` for one row per active client and `matches.csv` for every assigned job URL.",
    ]
    (ROOT / "summary.md").write_text("\n".join(report) + "\n", encoding="utf-8")
    print(json.dumps({"active": len(rows), "completed": len(complete),
                      "matches": sum(len(group) for group in matches.values())}))


if __name__ == "__main__":
    main()
