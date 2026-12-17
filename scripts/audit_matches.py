"""Read-only aggregate audit of the Dice match table."""

import argparse
import json
import os
from pathlib import Path


TABLE = "public.dice_scraped_jobs"
FIELDS = ("url", "applywizz_id", "company", "location", "job_type", "scraped_experience", "posted_at")


def summary_query(columns):
    """Build aggregate expressions from columns found in the live schema."""
    expressions = ["COUNT(*) AS total_rows"]
    for column in FIELDS:
        if column in columns:
            expressions.append(
                f"COUNT(*) FILTER (WHERE NULLIF(BTRIM({column}::text), '') IS NULL) AS missing_{column}"
            )
    return f"SELECT {', '.join(expressions)} FROM {TABLE}"


def audit(connection):
    """Return aggregate counts without reading candidate or job details."""
    connection.set_session(readonly=True, autocommit=False)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'dice_scraped_jobs' "
                "ORDER BY ordinal_position"
            )
            columns = [row[0] for row in cursor.fetchall()]
            if not columns:
                raise RuntimeError("public.dice_scraped_jobs was not found")

            cursor.execute(summary_query(columns))
            names = [item[0] for item in cursor.description]
            counts = dict(zip(names, cursor.fetchone()))

            if {"url", "applywizz_id"}.issubset(columns):
                cursor.execute(
                    "SELECT COUNT(*) FROM ("
                    "SELECT url, applywizz_id FROM public.dice_scraped_jobs "
                    "GROUP BY url, applywizz_id HAVING COUNT(*) > 1"
                    ") duplicate_pairs"
                )
                counts["duplicate_pair_groups"] = cursor.fetchone()[0]

            return {
                "table": TABLE,
                "columns": columns,
                "counts": counts,
                "limits": [
                    "Counts do not prove whether a job matches current client requirements.",
                    "Easy Apply, exact posting age, location, and sponsorship need source evidence or fields not guaranteed by this schema.",
                ],
            }
    finally:
        connection.rollback()


def main():
    parser = argparse.ArgumentParser(description="Read-only aggregate audit of Dice match rows")
    parser.add_argument("--connect", action="store_true", help="Explicitly allow a read-only database connection")
    parser.add_argument("--output", required=True, help="Local JSON report path")
    args = parser.parse_args()
    if not args.connect:
        parser.error("Pass --connect to run the read-only audit")

    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("DATABASE_URL is required")

    import psycopg2

    connection = psycopg2.connect(database_url)
    try:
        report = audit(connection)
    finally:
        connection.close()
    Path(args.output).write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"Wrote aggregate report to {args.output}")


if __name__ == "__main__":
    main()
