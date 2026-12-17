"""Bounded Dice dry run for active clients. This module never writes to PostgreSQL."""

import argparse
import csv
import json
import random
import re
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

try:
    from playwright.sync_api import TimeoutError as PlaywrightTimeout
except ImportError:
    class PlaywrightTimeout(Exception):
        pass

from config import ACTIVE_CLIENTS_URL, CLIENT_DETAILS_URL
from api_client import extract_client_requirements
from filtering import US_STATES, US_STATE_NAMES, filter_jobs_for_client


JOB_ID = re.compile(r"/job-detail/([a-f0-9-]{36})")
FIELDS = ("client", "url", "title", "company", "decision", "reason", "search_role", "search_location")


def fetch_json(url):
    with urlopen(url, timeout=20) as response:
        return json.load(response)


def dice_search_url(role, location, page=1):
    return "https://www.dice.com/jobs?" + urlencode({
        "q": role,
        "location": location,
        "countryCode": "US",
        "pageSize": "20",
        "page": str(page),
        "filters.postedDate": "THREE",
        "filters.easyApply": "true",
    })


def search_ids(page, role, location, limit):
    ids = []
    # Dice serves 20 results per search page; continue until the requested
    # total is reached or several consecutive pages add no new postings.
    max_pages = max(3, (limit + 19) // 20 + 2)
    empty_pages = 0
    for page_number in range(1, max_pages + 1):
        response = page.goto(dice_search_url(role, location, page_number),
                             wait_until="domcontentloaded", timeout=45000)
        if response is None or response.status >= 400:
            raise RuntimeError("search_http_error")
        if "filters.easyApply=true" not in page.url:
            raise RuntimeError("easy_apply_url_filter_missing")
        page.get_by_role("button", name="Remove Easy Apply filter").wait_for(timeout=15000)
        try:
            page.locator('a[href*="/job-detail/"]').first.wait_for(timeout=10000)
        except PlaywrightTimeout:
            text = page.locator("body").inner_text(timeout=5000).lower()
            if "access denied" in text or "captcha" in text or "verify you are human" in text:
                raise RuntimeError("search_blocked")
            empty_pages += 1
            if empty_pages >= 2:
                break
            continue
        links = page.locator('a[href*="/job-detail/"]').evaluate_all(
            "(links) => links.map(link => link.href)"
        )
        found_before = len(ids)
        for link in links:
            match = JOB_ID.search(link)
            if match and match.group(1) not in ids:
                ids.append(match.group(1))
            if len(ids) >= limit:
                return ids[:limit]
        if len(ids) == found_before:
            empty_pages += 1
            if empty_pages >= 2:
                break
        else:
            empty_pages = 0
        if len(ids) >= limit:
            break
    return ids


def choose_search(requirements):
    role = str(requirements.get("role") or "").strip()
    locations = requirements.get("locations") or []
    def is_us_location(value):
        pieces = [part.strip().lower() for part in str(value).split(",")]
        return any(part in US_STATES or part in US_STATE_NAMES or
                   part in {"united states", "usa", "us"} for part in pieces)
    preferred = next((str(loc) for loc in locations if is_us_location(loc)), None)
    return role, preferred


def select_random_clients(active_ids, client_limit, details_fetch=fetch_json):
    shuffled_ids = random.SystemRandom().sample(list(dict.fromkeys(active_ids)),
                                                len(set(active_ids)))
    selected = []
    screened = 0
    for applywizz_id in shuffled_ids:
        details_url = CLIENT_DETAILS_URL + "?" + urlencode({"applywizz_id": applywizz_id})
        requirements = extract_client_requirements(details_fetch(details_url))
        requirements.pop("applywizz_id", None)
        screened += 1
        role, location = choose_search(requirements)
        if role and location:
            selected.append((applywizz_id, requirements, role, location))
            if len(selected) == client_limit:
                break
    return selected, screened


def run(output_path, client_limit=3, job_limit=30, browser_factory=None):
    if not 1 <= client_limit <= 5 or not 1 <= job_limit <= 30:
        raise ValueError("client limit must be 1-5 and job limit must be 1-30")
    from playwright.sync_api import sync_playwright
    from jobspy_enhanced.dice import Dice

    active_ids = fetch_json(ACTIVE_CLIENTS_URL).get("applywizz_ids", [])
    selected_clients, screened_clients = select_random_clients(active_ids, client_limit)
    if len(selected_clients) < client_limit:
        raise RuntimeError(f"only {len(selected_clients)} US-eligible clients found after screening {screened_clients}")
    rows = []
    with sync_playwright() as playwright:
        browser = browser_factory(playwright) if browser_factory else playwright.chromium.launch(headless=True)
        page = browser.new_page()
        try:
            for index, (applywizz_id, requirements, role, location) in enumerate(selected_clients, 1):
                token = f"C{index:02d}"
                try:
                    job_ids = search_ids(page, role, location, job_limit)
                    scraper = Dice()
                    from concurrent.futures import ThreadPoolExecutor
                    with ThreadPoolExecutor(max_workers=5) as pool:
                        jobs = [job for job in pool.map(scraper._fetch_job_details, job_ids) if job]
                    reasons = {}
                    accepted = {job.job_url for job in filter_jobs_for_client(jobs, requirements, reasons)}
                    for job in jobs:
                        rows.append({
                            "client": token,
                            "url": job.job_url,
                            "title": job.title or "",
                            "company": job.company_name or "",
                            "decision": "accept" if job.job_url in accepted else "reject",
                            "reason": reasons.get(job.job_url, "unknown"),
                            "search_role": role,
                            "search_location": location,
                        })
                    if not jobs:
                        rows.append(dict(client=token, decision="no_jobs", reason="no_parsed_jobs",
                                         search_role=role, search_location=location))
                except Exception as error:
                    rows.append(dict(client=token, decision="error",
                                     reason=str(error) if isinstance(error, RuntimeError)
                                     else type(error).__name__))
        finally:
            browser.close()
    with Path(output_path).open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bounded live Dice matching dry run")
    parser.add_argument("--output", required=True)
    parser.add_argument("--clients", type=int, default=3)
    parser.add_argument("--jobs-per-client", type=int, default=30)
    args = parser.parse_args()
    results = run(args.output, args.clients, args.jobs_per_client)
    counts = {}
    for row in results:
        counts[row["decision"]] = counts.get(row["decision"], 0) + 1
    print(json.dumps(counts, sort_keys=True))
