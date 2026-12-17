"""Compare assigned Dice jobs with their live structured page fields."""

import csv
import json
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from bs4 import BeautifulSoup
from jobspy_enhanced.dice import Dice
from jobspy_enhanced.dice.util import extract_dice_employment_type


ROOT = Path("reports/full-active-dry-run")
FIELDS = ("applywizz_id", "job_url", "title_matches", "date_matches",
          "source_title", "source_date", "source_employment_type", "source_badges",
          "source_location_region", "internal_apply_marker", "review_reason")


def fetch_source(url):
    try:
        return read_source(url)
    except Exception as error:
        return {"title": "", "date": "", "employment": "", "badges": "",
                "region": "", "internal": False, "error": type(error).__name__}


def read_source(url):
    response = Dice().session.get(url, timeout=15)
    response.raise_for_status()
    soup = BeautifulSoup(response.text, "html.parser")
    structured = None
    for script in soup.find_all("script", type="application/ld+json"):
        try:
            item = json.loads(script.string or script.get_text())
        except (TypeError, ValueError):
            continue
        if isinstance(item, dict) and item.get("@type") == "JobPosting":
            structured = item
            break
    if not structured:
        raise ValueError("no_jobposting_jsonld")
    location = structured.get("jobLocation") or {}
    address = location.get("address") if isinstance(location, dict) else {}
    if not isinstance(address, dict):
        address = {}
    raw = response.text
    return {
        "title": structured.get("title") or "",
        "date": structured.get("datePosted") or "",
        "employment": structured.get("employmentType") or "",
        "badges": extract_dice_employment_type(soup, structured) or "",
        "region": address.get("addressRegion") or "",
        "internal": bool(re.search(r'applyType(?:\\?")?\s*:\s*\\?"Internal\\?"', raw)),
    }


def main():
    with (ROOT / "matches.csv").open(encoding="utf-8", newline="") as handle:
        matches = list(csv.DictReader(handle))
    urls = list(dict.fromkeys(row["job_url"] for row in matches))
    with ThreadPoolExecutor(max_workers=5) as pool:
        sources = dict(zip(urls, pool.map(fetch_source, urls)))
    rows = []
    for match in matches:
        source = sources[match["job_url"]]
        title_matches = source["title"].strip().casefold() == match["job_role"].strip().casefold()
        date_matches = source["date"][:10] == match["posted_at"][:10]
        badges = source["badges"].lower()
        concerns = []
        if source.get("error"):
            concerns.append("source_fetch_error")
        if not title_matches:
            concerns.append("title_mismatch")
        if not date_matches:
            concerns.append("date_mismatch")
        if "contract" in match["job_type"].lower() and not re.search(r'\bw-?2\b', badges):
            concerns.append("contract_without_w2_badge")
        if re.search(r'\bw-?2\b', badges) and ("independent" in badges or "corp to corp" in badges):
            concerns.append("mixed_contract_badges")
        rows.append({
            "applywizz_id": match["applywizz_id"], "job_url": match["job_url"],
            "title_matches": title_matches, "date_matches": date_matches,
            "source_title": source["title"], "source_date": source["date"],
            "source_employment_type": source["employment"], "source_badges": source["badges"],
            "source_location_region": source["region"],
            "internal_apply_marker": source["internal"],
            "review_reason": "|".join(concerns),
        })
    with (ROOT / "source_audit.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    from collections import Counter
    concerns = Counter(reason for row in rows for reason in row["review_reason"].split("|") if reason)
    print(json.dumps({"matches_checked": len(rows), "unique_pages": len(urls), "concerns": concerns}, default=dict))


if __name__ == "__main__":
    main()
