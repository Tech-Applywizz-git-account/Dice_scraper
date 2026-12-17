---
name: verify
description: Verify the ApplyWizz Dice scraper CLI workflows, offline filter reports, and test suites. Use after changing filtering, worker search, API parsing, or batch scripts to launch checks, run a doctor check, drive a feature, and capture CSV/log evidence.
---

# Verify ApplyWizz Dice scraper

This skill drives the ApplyWizz Dice scraper from its CLI entrypoints. There is no web UI or local HTTP server; each workflow runs as a short-lived Python process.

## Launch

This repo has no long-running local server for verification. Launch means preparing a clean Python environment and isolated scratch/evidence directories per run.

1. Pick a unique run ID and create isolated directories outside the repo:

```sh
RUN_ID="$(date +%Y%m%d-%H%M%S)"
VERIFY_SCRATCH="/tmp/dice-verify-scratch-$RUN_ID"
VERIFY_EVIDENCE="/tmp/dice-verify-evidence-$RUN_ID"
mkdir -p "$VERIFY_SCRATCH" "$VERIFY_EVIDENCE"
```

2. Ensure Python 3.10+ has the runtime dependencies from `requirements.txt` (and `playwright` if driving `live_dry_run.py` or `tests/test_live_dry_run.py`):

```sh
python3 -m pip install -r requirements.txt
```

3. For production-like RQ worker/scheduler runs (not covered by offline or `--test-mode` verification), `REDIS_URL` and `DATABASE_URL` must be set and `public.dice_scraped_jobs` with unique `(url, applywizz_id)` must exist.

## Doctor

Run this read-only check before driving any feature, and again after any unexpected failure:

```sh
python3 -c "
import sys, pathlib
assert sys.version_info >= (3, 10), f'Need Python 3.10+, got {sys.version}'
for name in ('worker.py', 'filtering.py', 'matching_report.py', 'tests/fixtures/matching_cases.json'):
    assert pathlib.Path(name).is_file(), f'Missing {name}'
print('python:', sys.version.split()[0])
for mod in ('pydantic', 'requests', 'bs4', 'playwright'):
    try:
        __import__(mod)
        print(mod + ': ok')
    except ImportError as e:
        print(mod + ': MISSING -', e)
"
```

- `matching_report.py` requires only the Python standard library.
- `tests/` and `test_filtering.py` require `requirements.txt` (`pydantic`, `requests`, `bs4`) plus `playwright` for `tests/test_live_dry_run.py`.
- `worker.py --test-mode` and `scripts/process_clients_csv.py` require `requirements.txt` and outbound network access to ApplyWizz APIs and Dice.

## Drive

Read [features/README.md](features/README.md) first, then follow the matching feature file under `features/`.

- Keep each run isolated by passing explicit `--output` or `--csv` paths under `$VERIFY_SCRATCH` or `$VERIFY_EVIDENCE` instead of writing to shared default paths in `local-data/output/`.
- Never commit or log personal client details (`applywizz_id` records, names, emails, or raw API payloads).
- When running `worker.py --test-mode`, verify by inspecting stdout and the output CSV path that no Redis connection or PostgreSQL write occurred (`to_db=False`).

## Evidence

Capture both the terminal transcript (command, stdout, stderr, exit code) and the generated output artifact under `$VERIFY_EVIDENCE`:

- For `matching_report.py`, save stdout/stderr to `$VERIFY_EVIDENCE/<feature>.log` and write the CSV directly to `$VERIFY_EVIDENCE/<feature>.csv` (or copy it there before cleanup).
- For `unittest`, save the full test runner output and exit code to `$VERIFY_EVIDENCE/<feature>.log`.
- For `worker.py --test-mode` and `scripts.process_clients_csv`, save stdout/stderr and the output CSV header plus row count without exposing client PII in shared logs or repo files.

Proof standards:

- Run the real CLI entrypoint; do not call internal helpers in place of the documented command.
- Verify side effects (created CSV file exists, non-empty, expected columns and row counts) alongside exit code `0`.

## Cleanup

Remove only the scratch directory created by the run. Never delete `$VERIFY_EVIDENCE`, and never kill unrelated Python processes by name:

```sh
rm -rf "$VERIFY_SCRATCH"
ls -la "$VERIFY_EVIDENCE"
```

## Helpers

No standalone helper scripts are shipped; every check runs directly with `python3` from the repository root.
