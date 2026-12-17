# Audit existing Dice matches

The audit reports aggregate counts from `public.dice_scraped_jobs`. It does not change rows or expose client details. The report is a starting point for a cleanup proposal, not a list of rows to delete.

## Run the read-only audit

Use a database account with `SELECT` access. Set `DATABASE_URL` in your shell, then run:

```sh
python3 scripts/audit_matches.py --connect --output /tmp/dice-match-audit.json
```

The command requests a read-only transaction and writes the aggregate report to the given local file. It does not call `database.upsert_jobs`. Run it only after checking that the URL points to the intended database.

## Review the counts

The report lists the live columns, total rows, missing values for known match fields, and duplicate `(url, applywizz_id)` groups. A missing value is a suspect row, not proof of a bad match. The text in `posted_at` may not contain a parseable timestamp. The current schema does not guarantee a stored Easy Apply flag or a copy of the client requirements used at scrape time.

Compare the counts with the dry-run report. Review a small sample of suspect rows and preserve any human review decisions. Keep client names, contact details, and resume information out of the report.

## Prepare a cleanup proposal

For each suspect class, record the rule, row count, sample evidence, and one action. Use `keep` when the posting and requirements support the match. Use `re-evaluate` when evidence is missing or the old rule was wrong. Propose `remove` only when source evidence proves the row violates the agreed policy.

Before any production change, export the exact row IDs and full original rows to a controlled backup, preserve any related human review records, and test a transaction and rollback against a disposable database. Show the proposal to the operator. Do not delete production rows until the operator approves that exact set and action.
