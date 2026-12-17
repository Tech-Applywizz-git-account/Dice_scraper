# Dice scraper verification map

This directory is the maintained source for verifying the user-facing CLI workflows of the ApplyWizz Dice scraper. Read this index before driving the repo, then follow the matching feature file.

## Baseline preconditions

- Run commands from the repository root with Python 3.10+.
- Set `RUN_ID`, `VERIFY_SCRATCH=/tmp/dice-verify-scratch-$RUN_ID`, and `VERIFY_EVIDENCE=/tmp/dice-verify-evidence-$RUN_ID` so concurrent runs do not collide.
- Run the Doctor check in [../SKILL.md](../SKILL.md) and confirm the required modules for the target feature are installed.
- Never write candidate PII to tracked files, logs, or shared fixtures.

## Driving conventions

- Pass explicit `--output` or `--csv` paths under `$VERIFY_SCRATCH` or `$VERIFY_EVIDENCE` instead of relying on default paths in `local-data/output/`.
- Treat every command and flag as literal.
- Do not remove `$VERIFY_EVIDENCE` during cleanup.

## Proof and skip reporting

- CLI proof includes the exact command, stdout, stderr, exit code, and any generated CSV path.
- Record the feature ID and entry point used alongside the captured files.
- Report an unmet dependency or missing network/API prerequisite with the exact attempted command and error.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the user-visible behavior, followed by four H2 sections in order:

1. `Sub-features` lists short IDs with one line per behavior.
2. `How to get to it (user POV)` lists every user entry point.
3. `Driving it with CLI` starts with `Preconditions:` and pairs each action with an exact command and observable result.
4. `Gotchas` lists traps that can waste or invalidate a verification run.

## Features

- [Offline matching report](./offline-matching-report.md) covers `matching_report.py` synthetic fixture evaluation and CSV output.
- [Unit test suite](./unit-test-suite.md) covers offline `tests/` discovery and `test_filtering` verification.
- [Worker test mode](./worker-test-mode.md) covers `worker.py --test-mode` live client scraping without Redis or PostgreSQL writes.
- [CSV client workflow](./csv-client-workflow.md) covers `scripts.process_clients_csv` batch scraping from a local CSV file.
