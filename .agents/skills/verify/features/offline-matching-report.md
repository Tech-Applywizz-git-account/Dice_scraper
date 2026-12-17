# Offline matching report

The offline matching report evaluates `filtering.py` against a synthetic JSON fixture of client requirements and job postings and writes a per-job decision CSV without network or database access.

## Sub-features

- `report-default-fixture` evaluates `tests/fixtures/matching_cases.json` and writes a CSV report.
- `report-summary` prints the total synthetic decisions and disagreement count to stdout.

## How to get to it (user POV)

- Run `python3 matching_report.py --output <path>` in a terminal.
- Pass `--fixture <path>` to evaluate an alternate synthetic fixture file.

## Driving it with CLI

Preconditions:

- Python 3.10+ is available and the Doctor check confirms `matching_report.py` and `tests/fixtures/matching_cases.json` exist.
- `$VERIFY_EVIDENCE` exists and is writable.

- **Run default synthetic report.** Run `python3 matching_report.py --output "$VERIFY_EVIDENCE/matching_report.csv" > "$VERIFY_EVIDENCE/matching_report.log" 2>&1`. Exit code is `0`, and `$VERIFY_EVIDENCE/matching_report.log` ends with `Wrote <N> synthetic decisions; <M> disagree`.
- **Inspect CSV output.** Run `head -n 10 "$VERIFY_EVIDENCE/matching_report.csv"`. The header contains `url,title,expected,actual,agrees,reason` and each fixture row has an `accept` or `reject` decision with a rejection reason when rejected.

## Gotchas

- `--output` is required; omitting it exits with code `2`.
- The default `tests/fixtures/matching_cases.json` currently reports `1 disagree` on `fixture-1` (`easy_apply`); exit code is still `0` because the script reports disagreements rather than failing on them.
