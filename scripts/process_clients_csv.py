"""Run the legacy client CSV workflow without database writes."""

import argparse
import csv
import re
from pathlib import Path
from typing import Any

from dice_search import get_jobs_from_dice
from filtering import filter_jobs_for_client


def extract_years(exp_str: Any) -> float:
    if not exp_str:
        return 0.0
    match = re.search(r'(\d+(?:\.\d+)?)', str(exp_str))
    if match:
        return float(match.group(1))
    return 0.0


def process_clients(csv_path: str, test_mode: bool = False, output_path: str | None = None):
    results = []

    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        count = 0
        for row in reader:
            if test_mode and count >= 5:
                break

            awl_id = row.get('APW ID', '')
            name = row.get('Name', '')
            email = row.get('Email', '')
            target_role = row.get('Target Job Role', '')
            alt_roles = row.get('Alternate Job Roles', '')
            experience = row.get('Experience (years)', '')
            location = row.get('Location', '')
            country = row.get('Country', '')
            sponsorship = row.get('Sponsorship Required', '').strip().lower()
            work_pref = row.get('Work Preference', '').strip().lower()
            exclude_companies = row.get('Exclude Companies', '')

            if not awl_id or not str(awl_id).startswith('AWL'):
                continue

            print("\nProcessing client")

            search_roles = [target_role]
            if alt_roles and str(alt_roles).strip().lower() != 'na':
                search_roles.extend([r.strip() for r in alt_roles.split(',') if r.strip()])

            client_exp_raw = str(experience or '').strip()
            client_exp = extract_years(client_exp_raw)

            exclude_list = [c.strip().lower() for c in exclude_companies.split(',')] if exclude_companies and str(exclude_companies).strip().lower() != 'na' else []

            locations = [location.strip()] if location and str(location).strip() and str(location).strip().lower() != 'na' else ["United States"]

            requirements = {
                "role": target_role,
                "alternate_roles": alt_roles,
                "experience": client_exp,
                "experience_raw": client_exp_raw,
                "locations": locations,
                "work_preference": work_pref,
                "sponsorship": sponsorship,
                "exclude_companies": exclude_list
            }

            all_scraped = []
            for role in search_roles:
                if not role:
                    continue
                print("  Searching Dice")
                jobs = get_jobs_from_dice(role, location, country)
                all_scraped.extend(jobs)

            filtered = filter_jobs_for_client(all_scraped, requirements)
            client_jobs = {job.job_url: job for job in filtered}

            print(f"  Found {len(client_jobs)} matching jobs")
            for job in client_jobs.values():
                results.append({
                    'AWL-ID': awl_id,
                    'CLIENT NAME': name,
                    'EMAIL': email,
                    'DICE JOB LINKS': job.job_url,
                    'DICE JOB URL TITLE': job.title,
                    'DICE JOB URL COMPANY': job.company_name
                })

            count += 1

    target = Path(output_path) if output_path else Path("local-data/output") / (
        "final_results_test.csv" if test_mode else "final_results.csv"
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open('w', newline='', encoding='utf-8') as f:
        fieldnames = ['AWL-ID', 'CLIENT NAME', 'EMAIL', 'DICE JOB LINKS', 'DICE JOB URL TITLE', 'DICE JOB URL COMPANY']
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"\nDone! Processed {count} clients. Results saved to {target}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process clients from CSV and search Dice jobs.")
    parser.add_argument('csv_path', help="Path to the input CSV file")
    parser.add_argument('--test-mode', action='store_true', help="Only process the first 5 clients")
    parser.add_argument('--output', help="Output CSV path")
    args = parser.parse_args()

    process_clients(args.csv_path, args.test_mode, args.output)
