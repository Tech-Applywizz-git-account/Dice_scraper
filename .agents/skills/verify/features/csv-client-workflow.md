# CSV client workflow

The CSV client workflow reads candidate rows from a local CSV file, searches Dice for each client's target and alternate roles, filters results, and writes matched links to an output CSV without database writes.

## Sub-features

- `csv-batch-full` processes every valid `AWL` row in the input CSV.
- `csv-batch-test-mode` stops after the first 5 clients when `--test-mode` is passed.
- `csv-batch-output` writes results to `--output` instead of `local-data/output/final_results.csv`.

## How to get to it (user POV)

- Run `python3 -m scripts.process_clients_csv <INPUT.csv> --test-mode --output <path>` in a terminal.

## Driving it with CLI

Preconditions:

- Doctor confirms `pydantic`, `requests`, and `bs4` are installed.
- A synthetic input CSV exists at `$VERIFY_SCRATCH/input_clients.csv` with headers `APW ID,Name,Email,Target Job Role,Alternate Job Roles,Experience (years),Location,Country,Sponsorship Required,Work Preference,Exclude Companies`.
- Outbound network access to Dice is available.

- **Run CSV workflow in test mode.** Run `python3 -m scripts.process_clients_csv "$VERIFY_SCRATCH/input_clients.csv" --test-mode --output "$VERIFY_SCRATCH/final_results.csv" > "$VERIFY_EVIDENCE/csv-workflow.log" 2>&1`. Exit code is `0` and stdout contains `Done! Processed`.
- **Confirm output CSV structure.** Run `head -n 1 "$VERIFY_SCRATCH/final_results.csv" > "$VERIFY_EVIDENCE/csv-workflow-header.txt" && wc -l "$VERIFY_SCRATCH/final_results.csv" >> "$VERIFY_EVIDENCE/csv-workflow-header.txt"`. The header is `AWL-ID,CLIENT NAME,EMAIL,DICE JOB LINKS,DICE JOB URL TITLE,DICE JOB URL COMPANY`.

## Gotchas

- Rows whose `APW ID` does not start with `AWL` are silently skipped.
- Omitting `--output` writes to `local-data/output/final_results_test.csv` or `local-data/output/final_results.csv`.
