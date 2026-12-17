"""Resume a read-only run of the production worker for every active client."""

import csv
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

from config import ACTIVE_CLIENTS_URL
from worker import process_client


ROOT = Path("reports/full-active-dry-run")
CLIENTS = ROOT / "clients.jsonl"
MATCHES = ROOT / "matches.csv"
FIELDS = ("applywizz_id", "job_url", "job_role", "company", "job_location",
          "job_experience", "job_type", "search_keyword", "search_location", "posted_at")


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    response = requests.get(ACTIVE_CLIENTS_URL, timeout=30)
    response.raise_for_status()
    ids = list(dict.fromkeys(response.json().get("applywizz_ids", [])))
    completed = set()
    if CLIENTS.exists():
        with CLIENTS.open(encoding="utf-8") as handle:
            for line in handle:
                result = json.loads(line)
                if result["status"] == "complete":
                    completed.add(result["applywizz_id"])
    with CLIENTS.open("a", encoding="utf-8") as progress, MATCHES.open("a", newline="", encoding="utf-8") as matches:
        writer = csv.DictWriter(matches, fieldnames=FIELDS)
        if matches.tell() == 0:
            writer.writeheader()
        pending = [applywizz_id for applywizz_id in ids if applywizz_id not in completed]
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {pool.submit(process_client, applywizz_id, False): applywizz_id
                       for applywizz_id in pending}
            for future in as_completed(futures):
                applywizz_id = futures[future]
                try:
                    records = future.result()
                    for record in records:
                        writer.writerow({
                            "applywizz_id": applywizz_id,
                            "job_url": record.get("job_url", ""),
                            "job_role": record.get("job_role", ""),
                            "company": record.get("company", ""),
                            "job_location": record.get("job_location", ""),
                            "job_experience": record.get("job_experience", ""),
                            "job_type": record.get("job_type", ""),
                            "search_keyword": record.get("search_keyword", ""),
                            "search_location": record.get("search_location", ""),
                            "posted_at": record.get("posted_at", ""),
                        })
                    matches.flush()
                    result = {"applywizz_id": applywizz_id, "status": "complete", "matches": len(records)}
                except Exception as error:
                    result = {"applywizz_id": applywizz_id, "status": "error", "error": type(error).__name__}
                progress.write(json.dumps(result) + "\n")
                progress.flush()
                print(json.dumps(result), flush=True)
    print(json.dumps({"active_clients": len(ids), "previously_complete": len(completed),
                      "attempted": len(pending)}), flush=True)


if __name__ == "__main__":
    main()
