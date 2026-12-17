# Worker test mode

Worker test mode runs the real client-fetching, Dice scraping, and filtering pipeline for a bounded set of clients without connecting to Redis or writing to PostgreSQL, exporting matched jobs to a local CSV.

## Sub-features

- `worker-test-limit` fetches active clients from the ApplyWizz API and processes the first N clients.
- `worker-test-ids` processes an explicit comma-separated list of client IDs via `--clients`.
- `worker-test-csv` writes matched rows to a specified `--csv` path instead of PostgreSQL.

## How to get to it (user POV)

- Run `python3 worker.py --test-mode --limit <N> --csv <path>` in a terminal.
- Run `python3 worker.py --test-mode --clients <ID1,ID2> --csv <path>` in a terminal.

## Driving it with CLI

Preconditions:

- Doctor confirms `pydantic`, `requests`, and `bs4` are installed.
- Outbound network access to ApplyWizz APIs and Dice is available.
- `$VERIFY_SCRATCH` and `$VERIFY_EVIDENCE` exist.

- **Run bounded test scrape.** Run `python3 worker.py --test-mode --limit 2 --csv "$VERIFY_SCRATCH/test_results_clients.csv" > "$VERIFY_EVIDENCE/worker-test-mode.log" 2>&1`. Exit code is `0` and stdout contains `[SUCCESS] Saved` without any Redis or database write messages.
- **Verify CSV schema without leaking PII.** Run `head -n 1 "$VERIFY_SCRATCH/test_results_clients.csv" > "$VERIFY_EVIDENCE/worker-csv-header.txt" && wc -l "$VERIFY_SCRATCH/test_results_clients.csv" >> "$VERIFY_EVIDENCE/worker-csv-header.txt"`. The header starts with `awl_id,client_experience,client_location,client_preferred_locations,client_role`.

## Gotchas

- Omitting `--csv` writes to `local-data/output/test_results_clients.csv`, which collides across concurrent runs and may leave client data in the workspace.
- Do not copy the generated client CSV into tracked paths or shared logs because it contains client details.
