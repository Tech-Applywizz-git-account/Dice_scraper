# Dice matching quality plan

This plan helps job seekers receive correct Dice Easy Apply postings. It gives maintainers a reproducible decision report before changing stored matches. Run P1, P2, and P3 in order. Optimize only after P2 and P3 evidence is accepted.

## How to read this

One box is one unit of work. Every box names the evidence that checks it. Check a box only when its evidence exists. The execution workflow is `playbooks/autopilot-stack.md`; the operator lands reviewed changes. Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

## Program checklist

### Arm the program

- [ ] State this plan and its limits to the operator, then stop for an explicit execution request.
- [ ] On that request, create a goal only if the operator explicitly asks for a long-running goal.
- [ ] Read `AGENTS.md`, `REQUIREMENTS_AUDIT.md`, and the chosen `playbooks/` execution guide before each phase.
- [ ] If `origin/main` exists, run `git show origin/main:AGENTS.md` to compare the working contract with trunk; otherwise record that the file is local only.
- [ ] Skip an hourly audit and queue table unless the operator starts an autonomous program.

### Spawn owners

- [ ] Use one owner at a time unless isolated worktrees and non-overlapping files are proved.
- [ ] Run P1 before P2, then P3 after the operator reviews P2 output.

### PR mechanics

- [ ] Keep each PR within its named files and inspect the diff before commit.
- [ ] Run repo tests and lint available in that phase; record missing dependencies rather than claiming a pass.

### Verdict and merge

- [ ] Check each phase against its exact artifacts and rule. Production writes wait for operator review.
- [ ] Do not merge a failed or unverified phase. Preserve `applywizz_id` and URL uniqueness.

### Boot recipe

- [ ] Install locked Python dependencies in an isolated environment and run `python3 -m unittest test_filtering -q`.
- [ ] Run offline fixtures first. For live Dice checks, use a bounded client run and save sanitized JSONL plus job-page screenshots.
- [ ] Use no production PostgreSQL writes during P1 and P2. P3 database access is read-only.

## Build a safe dry-run decision report (P1)

**Depends on.** None.

**Files.**

- [ ] Create `tests/fixtures/matching_cases.json` with synthetic clients and Dice postings.
- [ ] Create `matching_report.py` for JSONL and CSV output without database imports.
- [ ] Edit `filtering.py` only to expose stable decision reason codes while preserving current acceptance behavior.

**Build.**

- [ ] Define `ClientRequirements`, `DicePosting`, and `MatchDecision` shapes in the plan's data contract.
- [ ] Make a CLI that runs offline fixtures first, then supports a bounded live Dice run for one named client with sanitized fields.
- [ ] Write accepted and rejected rows with source URL, reason code, observed fields, and no personal details.

**You see.**

- [ ] A local report lists accepted and rejected jobs and their reasons, with no PostgreSQL connection.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Run `python3 -m unittest test_filtering -q` and new `python3 -m unittest tests.test_matching_report -q`; fixture rows produce stable reason codes.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on the configured fast profile at the PR head.

- [ ] Lane 1. Inspect primary role match on the real report or Dice page. Save `p1-lane-1.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 2. Inspect alternate role match on the real report or Dice page. Save `p1-lane-2.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 3. Inspect unrelated role rejection on the real report or Dice page. Save `p1-lane-3.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 4. Inspect 2+ experience on the real report or Dice page. Save `p1-lane-4.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 5. Inspect 4+ experience on the real report or Dice page. Save `p1-lane-5.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 6. Inspect 0-2 range on the real report or Dice page. Save `p1-lane-6.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 7. Inspect 4-6 range on the real report or Dice page. Save `p1-lane-7.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 8. Inspect missing experience rejection on the real report or Dice page. Save `p1-lane-8.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 9. Inspect Easy Apply unknown rejection on the real report or Dice page. Save `p1-lane-9.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 10. Inspect duplicate URL within one client on the real report or Dice page. Save `p1-lane-10.png`. Pass when the observed decision and evidence match the labeled rule.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. report rows per input posting.
- [ ] Probe. Run the same bounded fixture set at trunk and the phase head; record both outputs.
- [ ] Baseline. Record the trunk value before the phase head value.
- [ ] Rule. Every fetched posting produces exactly one decision row.

**Review gate.** None. P1 produces a diagnostic report and changes no production match policy.


**Merge.**

- [ ] Record the verified head and operator decision; leave production deployment and database deletion as separate actions.

## Enforce the agreed Dice matching rules (P2)

**Depends on.** P1 report and fixtures.

**Files.**

- [ ] Edit `api_client.py` to normalize client requirements.
- [ ] Edit `process_clients.py` and `jobspy_enhanced/dice/__init__.py` to request and extract required Dice fields.
- [ ] Edit `filtering.py` and `test_filtering.py` to enforce the agreed policy.

**Build.**

- [ ] Check Easy Apply on the posting, exact 72-hour age, employment type, experience, role, location, sponsorship, and exclusions.
- [ ] Search full-time and W2 contract candidates while rejecting other contract types and internships after parsing.
- [ ] Keep source evidence and one reason code per rejected posting; compare P1 and P2 report outputs.

**You see.**

- [ ] The dummy client and synthetic clients produce the expected accepted and rejected URL sets.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Run `python3 -m unittest test_filtering -q` and the report tests; assert the agreed cases and each missing-field rejection.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on the configured fast profile at the PR head.

- [ ] Lane 1. Inspect Easy Apply confirmed on the real report or Dice page. Save `p2-lane-1.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 2. Inspect Easy Apply missing on the real report or Dice page. Save `p2-lane-2.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 3. Inspect full-time accepted on the real report or Dice page. Save `p2-lane-3.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 4. Inspect W2 contract accepted on the real report or Dice page. Save `p2-lane-4.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 5. Inspect other contract rejected on the real report or Dice page. Save `p2-lane-5.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 6. Inspect exact 72-hour cutoff on the real report or Dice page. Save `p2-lane-6.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 7. Inspect missing posted date on the real report or Dice page. Save `p2-lane-7.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 8. Inspect sponsorship positive on the real report or Dice page. Save `p2-lane-8.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 9. Inspect remote preferred-state eligibility on the real report or Dice page. Save `p2-lane-9.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 10. Inspect excluded employer alias on the real report or Dice page. Save `p2-lane-10.png`. Pass when the observed decision and evidence match the labeled rule.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. unexpected accepted or rejected fixtures.
- [ ] Probe. Run the same bounded fixture set at trunk and the phase head; record both outputs.
- [ ] Baseline. Record the trunk value before the phase head value.
- [ ] Rule. Zero unexpected decisions in the labeled fixture set.

**Review gate.** The operator reviews accepted and rejected real-posting samples before production writes are enabled.

- [ ] Show the operator the sanitized report, a screenshot of a representative job, and a short video of report inspection before production effects.

**Merge.**

- [ ] Record the verified head and operator decision; leave production deployment and database deletion as separate actions.

## Audit existing match rows and prepare cleanup (P3)

**Depends on.** P2 rules pass and operator review.

**Files.**

- [ ] Create `scripts/audit_matches.py` with read-only SQL and redacted report output.
- [ ] Create `docs/dice-data-cleanup.md` with counts, sample review, and a proposed reversible migration.
- [ ] Edit no production rows in this PR.

**Build.**

- [ ] Inspect the actual `public.dice_scraped_jobs` schema and review table in a disposable or read-only session.
- [ ] Count rows by suspect rule and sample both reviewed and unreviewed rows without exposing client personal data.
- [ ] Propose exact keep, re-evaluate, and remove criteria with a rollback procedure; request separate approval before any deletion.

**You see.**

- [ ] A local audit report identifies suspect row classes without changing database rows.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Run audit query tests against a disposable PostgreSQL database and assert zero write statements.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked. Ten lanes on the configured fast profile at the PR head.

- [ ] Lane 1. Inspect schema inspection on the real report or Dice page. Save `p3-lane-1.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 2. Inspect duplicate key count on the real report or Dice page. Save `p3-lane-2.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 3. Inspect missing Easy Apply count on the real report or Dice page. Save `p3-lane-3.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 4. Inspect unknown employment count on the real report or Dice page. Save `p3-lane-4.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 5. Inspect out-of-window count on the real report or Dice page. Save `p3-lane-5.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 6. Inspect unknown experience count on the real report or Dice page. Save `p3-lane-6.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 7. Inspect location mismatch sample on the real report or Dice page. Save `p3-lane-7.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 8. Inspect sponsorship mismatch sample on the real report or Dice page. Save `p3-lane-8.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 9. Inspect reviewed row sample on the real report or Dice page. Save `p3-lane-9.png`. Pass when the observed decision and evidence match the labeled rule.
- [ ] Lane 10. Inspect rollback proposal inspection on the real report or Dice page. Save `p3-lane-10.png`. Pass when the observed decision and evidence match the labeled rule.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. database rows changed by audit.
- [ ] Probe. Run the same bounded fixture set at trunk and the phase head; record both outputs.
- [ ] Baseline. Record the trunk value before the phase head value.
- [ ] Rule. Zero production rows changed.

**Review gate.** The operator reviews the cleanup proposal; no deletion is part of P3.

- [ ] Show the operator the sanitized report, a screenshot of a representative job, and a short video of report inspection before production effects.

**Merge.**

- [ ] Record the verified head and operator decision; leave production deployment and database deletion as separate actions.

## Close the program

- [ ] Recheck every phase box against its evidence and report remaining failed rules.
- [ ] Hand the operator the accepted and rejected samples and the exact production-write boundary.

## Appendix A. Prototype evidence

The Dice search page was inspected through Playwright MCP during discovery. It exposes Easy Apply, posted date, experience level, work setting, employment type, employer type, distance, and sponsorship filters. Recheck the live page when implementing.

## Appendix B. Alternatives rejected

- A shared global job pool is deferred. The current per-client queue remains until match quality is measured.
- `run_contract_test.py` is excluded because it overrides contract filtering and does not test the agreed policy.

## Appendix C. Risks

- The current Python environment lacked `pandas`. Restore dependencies before judging test failures.
- The live client API and Dice can change. Use synthetic fixtures for repeatable tests and bounded live runs for integration evidence.
- An exact posted-time cutoff may be unavailable for some jobs. Reject ambiguous dates under the agreed rule.
- The production match table DDL is not in `create_table.sql`. Inspect the real schema before P3.
- Optimization is a follow-on phase. Measure repeated queries, cache freshness, and worker throughput after correct matches are proved.

## Appendix D. Links and reading list

- `AGENTS.md` and `REQUIREMENTS_AUDIT.md` state the pipeline and agreed rules.
- `scheduler.py`, `worker.py`, `api_client.py`, `process_clients.py`, `filtering.py`, `database.py`, and `jobspy_enhanced/dice/__init__.py` own the current path.
- The parent performs final verification and reports any missing live control capability.

