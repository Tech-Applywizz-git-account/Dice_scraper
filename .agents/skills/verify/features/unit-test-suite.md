# Unit test suite

The offline unit test suites verify matching policy, Dice search helpers, privacy logging, audit helpers, and filtering rules without calling live ApplyWizz APIs or PostgreSQL.

## Sub-features

- `tests-discover` runs all unit tests under `tests/`.
- `tests-filtering` runs the root `test_filtering.py` suite.

## How to get to it (user POV)

- Run `python3 -m unittest discover -s tests -q` from the repository root.
- Run `python3 -m unittest test_filtering -q` from the repository root.

## Driving it with CLI

Preconditions:

- Doctor confirms `pydantic`, `requests`, `bs4`, and `playwright` are installed.
- `$VERIFY_EVIDENCE` exists and is writable.

- **Run tests directory.** Run `python3 -m unittest discover -s tests -q > "$VERIFY_EVIDENCE/unittest-tests.log" 2>&1`. Exit code is `0` and the log ends with `OK`.
- **Run filtering suite.** Run `python3 -m unittest test_filtering -q > "$VERIFY_EVIDENCE/unittest-filtering.log" 2>&1`. Exit code is `0` and the log ends with `OK`.

## Gotchas

- `tests/test_live_dry_run.py` imports `playwright` at load time even though `playwright` is not listed in `requirements.txt`. Missing `playwright` causes `unittest discover` to fail module import.
- Running with a system Python that lacks `requirements.txt` (`pydantic`, `requests`, `bs4`) fails with `ModuleNotFoundError`.
