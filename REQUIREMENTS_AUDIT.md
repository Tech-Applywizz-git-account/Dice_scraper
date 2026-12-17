# Client matching requirements audit

This audit compares the current code with the matching rules agreed for the first dry run. A match is one Dice URL for one `applywizz_id`. Test the rules before changing which jobs are stored.

## Source and decision path

`scheduler.py` obtains active IDs. `worker.py` fetches each client's details through `api_client.py`, searches Dice by role and location, calls `filter_jobs_for_client`, then writes accepted jobs to `public.dice_scraped_jobs`. The scraper does not read client tables directly.

| Requirement | Current source and rule | Gap to resolve | Check before implementation |
| --- | --- | --- | --- |
| Easy Apply | `process_clients.py` requests Easy Apply, but the Dice search request does not send that filter. | Jobs without Easy Apply can enter the candidate set. | Require confirmed Dice Easy Apply on each accepted posting. Exclude unknown status. |
| Client identity | `client.applywizz_id` is extracted, but `worker.py` writes the queued ID. | A response for a different ID is not rejected. | Mismatched ID must stop the client task without storing rows. |
| Primary and alternate roles | `additional_information.role`, `alternate_job_roles`, fallback `client.job_role_preferences`, and job-role metadata. `worker.py` searches the first four roles. | Role text is not consistently cleaned. Metadata expansion and ordering can omit a client role. | Match the primary role, an alternate role, or a clear title equivalent. A shared skill alone is insufficient. Search priority is deterministic. |
| Location | `client.location_preferences`, residence, and country. | Country is always appended; the filter treats it as nationwide. A specific city or state can be bypassed. | Match only U.S. job locations named by the client's preferences. An explicit United States preference is nationwide. Relocation willingness does not widen those preferences. Ignore non-U.S. preferences for this Dice workflow. |
| Work mode | `additional_information.work_preferences`, with limited fallback from location preferences. | Remote synonyms are missed. Dice parsing does not populate `is_remote`, which the remote filter requires. Hybrid detection relies on text. | Require evidence that a remote posting permits work from at least one preferred U.S. location. Exclude it when the permitted location is unclear. |
| Experience and seniority | `additional_information.experience` becomes the first number found. Fixed thresholds filter job experience and title seniority. | Missing experience becomes zero. Company boilerplate can be mistaken for job experience. A role containing `Manager` can be rejected solely by a fixed threshold. | For the current test, exclude postings without a stated job experience requirement. Treat a stated range as an interval and accept when the client's years are inside it or at most one year outside it. Treat `N+` as a lower bound and accept when the client has at least `N - 1` years. |
| Employment type | Dice search requests full-time jobs; filter also accepts W2 contracts and zero-experience internships. | Search excludes W2 contracts that policy allows. The filter allows internships that policy excludes. Missing type is rejected. | Accept full-time jobs and W2 contracts. Reject other contracts and internships. Align search and filter. |
| Sponsorship | `client.sponsorship` is converted by Python truthiness. | Text `"No"` becomes `"yes"`. The job check catches only a few negative phrases. | When a client needs sponsorship, require explicit positive evidence from the posting. Exclude postings with missing or unclear sponsorship information for that client. |
| Posting age | `config.HOURS_OLD` defaults to 72; Dice search maps it to the Last 3 days filter. | The result is not checked against an exact 72-hour cutoff before insertion. | Search and accept only postings verifiably posted within the last 72 hours. Exclude missing or ambiguous posting dates. |
| Excluded companies | `additional_information.exclude_companies` is parsed as text. | Null or list values can fail extraction. Substring matching can exclude unrelated companies. | Compare normalized company names and known aliases. A mere substring is insufficient. If exclusions exist and the employer is unknown, exclude the posting. |
| Other client preferences | `additional_information` may contain client-specific instructions. | The filter hardcodes `client_prefs = "na"`; these instructions are ignored. | Flag instructions that cannot be reliably converted to a rule for human review and keep affected postings out of the matched list. |
| Relocation | `willing_to_relocate` is extracted. | The filter does not use it. | Keep preferred U.S. locations authoritative. Relocation willingness can permit a preferred location away from the client's residence, but does not add new locations. |
| Match history | `database.py` inserts by `(url, applywizz_id)` and skips conflicts. | Stored matches lack a requirements snapshot or rule version. Corrected postings do not update existing rows. | Preserve review history and make changed decisions auditable. |

## Order of work

For a client with 3 years, `2+`, `4+`, `0-2`, and `4-6` all qualify. `5+` and `6-8` do not. These examples define the experience fixtures before code changes.

1. Build a fixture set with the dummy client and representative, redacted clients. Label expected accept, reject, and review outcomes for each requirement above.
2. Run the current scraper without PostgreSQL writes. Save local reports of candidate URLs, decisions, and reasons. Compare output with the labeled fixtures.
3. Fix requirement parsing, then job-field extraction, then matching rules. Verify each change against the fixtures and record changed matches.
4. Have the operator review samples of accepted and rejected real postings before enabling new production writes.
5. Inspect the actual PostgreSQL schema and count suspect rows by failure type. Review rows with human decisions before preparing a reversible cleanup migration.
6. Optimize search, caching, concurrency, and queue behavior only after match quality is measurable.

## Evidence limits

No live PostgreSQL connection was available in this workspace. `create_table.sql` defines `dice_jobs`, not the `dice_scraped_jobs` match table. The existing `test_filtering.py` suite could not start in the current Python environment because `pandas` is missing.
