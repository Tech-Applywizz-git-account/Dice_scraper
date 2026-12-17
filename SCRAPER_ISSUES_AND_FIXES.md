# Dice Scraper — Issues & Fixes Log

This document tracks all issues identified in the Dice scraper pipeline, their root causes, proposed fixes, and verification status.

## Issue Tracker

| # | Area | Summary | Status |
|---|---|---|---|
| 1 | Scraper (`dice`) | `is_remote` is never set on `JobPost` (remote-only clients get 0 jobs) | Approved |
| 2 | Filtering / API | Location filtering is bypassed by `"United States"` fallback & city+state matching | Approved (keep `"United States"` in `api_client.py`, enforce states/cities in `filtering.py`) |
| 3 | Scraper / Client | Query hardcodes `FULL_TIME` & ignores `easy_apply`, `distance`, `offset` | Approved (keep `FULL_TIME` + wire `filters.easyApply=true`, `distance`, `offset`) |
| 4 | Filtering | `.NET`, `C#`, and `Fullstack` role matching regexes fail | Approved |
| 5 | Filtering | Unbounded `.*?` role matching, broken `unrelated_keywords` guard, unordered `set()` | Approved |
| 6 | Filtering | `SENIORITY_LEAD_REGEX` blocks `Product Manager` / `Project Manager` < 5 yrs exp | Approved |
| 7 | API Client | Crashes on `null` `exclude_companies`/`location_preferences`, `"No"` sponsorship bug, uncleaned roles | Approved |
| 8 | Filtering | `client_prefs` hardcoded to `"na"` + circular import with `scripts/process_clients_csv.py` | Approved (move to `filtering.py`, read `client_preferences` if provided else `"na"`) |
| 9 | Scraper (`dice`) | Per-job headless Playwright launched inside 10-thread pool | Approved (2-stage: 1 shared async browser, max 4 tabs, asset blocking) |
| 10 | Scraper (`dice`) | Thread-unsafe shared `requests.Session` and `self.seen_urls` across 10 threads | Approved (thread-local Session + retry + Lock on `seen_urls`) |
| 11 | Scraper (`dice`) | Blind UUID regex scrapes recommended jobs and traps pagination up to 30 pages | Queued |
| 12 | Scraper (`dice/util`) | `clean_description` corrupts UTF-8 and glues adjacent HTML words together | Queued |
| 13 | Scraper / Filtering | Experience extraction false-matches company boilerplate (`25+ years`) & only checks lower bound | Queued |
| 14 | Scraper (`dice`) | Fragile `__NEXT_DATA__`, JSON-LD `jobLocation` list, and unguarded `float()` salary parsing | Queued |
| 15 | Filtering | Sponsorship and hybrid checks miss common phrasing and header badges | Queued |
| 16 | Scale / Network | No cross-worker Redis query cache, unbounded `DICE_CACHE` caching `[]`, missing HTTP timeouts | Queued |
| 17 | Database | Missing `CREATE TABLE` DDL; `upsert_jobs` drops `job_url_direct`, `employment_type`, `compensation`, `skills` | Queued |
| 18 | Test dashboard | Its scoring rules contradicted `filtering.py` | Closed by removing the unused dashboard |
| 19 | Test dashboard | The UI and API were not part of the production deployment | Closed by removing the unused dashboard |
| 20 | Packaging / CI | Missing `playwright` dependency, unused `jobspy_enhanced` boards, CI doesn't run `test_filtering.py` | Queued |

---

## Batch 1: Issues #1 – #5 (Details & Proposed Fixes)

### 1. `is_remote` is never set on `JobPost` (Remote-only clients get 0 jobs)
- **Files:** `jobspy_enhanced/dice/__init__.py` (L273–284, L312–323, L362–373), `jobspy_enhanced/dice/util.py`, `filtering.py` (L495–506, L636–639)
- **Root Cause:** None of `_process_next_data_job`, `_process_structured_job`, or `_parse_job_detail_page` populate `is_remote` when instantiating `JobPost`, so `job.is_remote` is always `None`. In `filtering.py`, `if work_pref == 'remote': if not is_remote: continue` rejects every job for remote-only clients, and the remote branches in `matches_location_preference` never run.
- **Proposed Fix:**
  1. Add `extract_is_remote(soup, job_data=None, location_raw=None, title=None) -> bool` in `jobspy_enhanced/dice/util.py` that checks:
     - Structured fields in `job_data`: `isRemote` (bool), `workplaceTypes` / `workSetting` containing `"remote"`, or JSON-LD `jobLocationType == "TELECOMMUTE"`.
     - Header card badges (`data-testid="job-detail-header-card"` -> `SeuiInfoBadge` / `badge` / `chip`) for `"remote"` (excluding `"not remote"` / `"no remote"`).
     - `location_raw` or `title` matching `\bremote\b` (case-insensitive), or `scraper_input.is_remote` when explicitly filtered.
  2. Pass `is_remote=is_remote` into `JobPost(...)` in all three builder methods in `jobspy_enhanced/dice/__init__.py`.
- **Verification:** Add unit tests in `test_filtering.py` covering remote extraction from `__NEXT_DATA__`, JSON-LD `TELECOMMUTE`, header card badge, and end-to-end `filter_jobs_for_client` with `work_preference="remote"`.

---

### 2. Location filtering is bypassed for every client
- **Files:** `api_client.py` (L171–175), `filtering.py` (L415–549)
- **Root Cause:**
  1. `extract_client_requirements` unconditionally appends `country` (`"United States"`) to `requirements["locations"]`, even when the client specified `"Connecticut"` or `"Dallas, TX"`.
  2. `matches_location_preference` loops over `location_preferences` first and returns `True` immediately on `"united states"` / `"usa"` / `"us"` (L431–433) or any non-US country alias (L442–448), bypassing all state and city checks.
  3. For `"City, State"` preferences like `"Dallas, TX"`, `matches_location_preference` extracts both `pref_cities = {"dallas"}` and `pref_state_codes = {"tx"}`, then short-circuits on `if job_state_code in pref_state_codes: return True` (L534–535), accepting jobs anywhere in Texas (e.g., El Paso).
- **Proposed Fix (Updated per User Decision):**
  1. Keep `"United States"` in `api_client.py` `locations` list as required.
  2. In `matches_location_preference` (`filtering.py`): parse all specific state codes, state names, and cities **first**. Only treat country-level entries (`"united states"`, `"united kingdom"`, etc.) as nationwide wildcards when `pref_state_codes`, `pref_state_names`, and `pref_cities` are all empty.
  3. Track city-specific preferences so a `"Dallas, TX"` preference requires a city match (`"dallas"`) when the job has a city, rather than matching every city in `"TX"`.
- **Verification:** Add an integration test in `test_filtering.py` passing the output of `extract_client_requirements(...)` directly into `filter_jobs_for_client(...)` to prove out-of-state and out-of-city jobs are rejected.

---

### 3. Dice query hardcodes `FULL_TIME` & ignores `easy_apply`, `distance`, `offset`
- **Files:** `scripts/process_clients_csv.py` (L37–46), `jobspy_enhanced/dice/__init__.py` (L70–90, L118–146)
- **Root Cause:**
  - `get_jobs_from_dice` hardcodes `easy_apply=True` and `job_type=JobType.FULL_TIME`.
  - `Dice._scrape_page` sends `filters.employmentType=FULLTIME` to Dice, pre-filtering out `Contract W2` and `Internship` jobs before `filtering.matches_employment_type` can evaluate them.
  - Meanwhile `Dice._scrape_page` completely ignores `scraper_input.easy_apply`, `scraper_input.distance` (hardcodes `radius="30"`), and `scraper_input.offset` (always starts at `page = 1`).
- **Proposed Fix (Updated per User Decision):**
  1. Keep `job_type=JobType.FULL_TIME` and `easy_apply=True` in `scripts/process_clients_csv.py` as required.
  2. In `Dice._scrape_page`: wire `scraper_input.easy_apply` (`params["filters.easyApply"] = "true"`), `scraper_input.distance` (`str(self.scraper_input.distance)` when set), and `scraper_input.offset` (`page = (self.scraper_input.offset // self.jobs_per_page) + 1` in `Dice.scrape`).
- **Verification:** Unit-test Dice URL parameter construction for `easy_apply=True`, `distance`, `offset`, and `job_type=JobType.FULL_TIME`.

---

### 4. `.NET`, `C#`, and `Fullstack` role matching regexes fail
- **Files:** `filtering.py` (L206–211)
- **Root Cause:**
  - `re.search(r'\b(\.net|dotnet|c\#)\b', title_lower)` fails on `".net developer"` and `"c# developer"` because `.` and `#` are `\W` characters, so `\b` does not match between whitespace/start-of-string and `.` or between `#` and whitespace.
  - Step 3 only runs when `role_clean` is literally `".net"` or `"full stack"`, so `".net developer"`, `"senior .net"`, and `"full stack engineer"` skip it. `"fullstack"` (one word) also fails to match `"full stack"`.
- **Proposed Fix:**
  1. Use lookaround boundaries `(?<!\w)` and `(?!\w)` instead of `\b` when matching tokens containing `.` or `#` (e.g., `r'(?<!\w)(\.net|dotnet|c\#)(?!\w)'`).
  2. Trigger `.net` / `c#` / `dotnet` normalization whenever `role_clean` contains `.net`, `dotnet`, or `c#` (not only exact equality), and normalize `fullstack` <-> `full stack` in both `role_clean` and `title_clean`.
- **Verification:** Add test cases in `test_filtering.py` for `".NET Developer"` matching `"Senior .NET / C# Engineer"` and `"Full Stack Developer"` matching `"Fullstack Engineer"`.

---

### 5. Role matching false positives, broken `unrelated_keywords` guard, and unordered `set()`
- **Files:** `filtering.py` (L58–126, L167–219), `worker.py` (L11–36)
- **Root Cause:**
  1. `filtering.py:L183-185` checks `if not any(kw in role for role in allowed_roles for kw in unrelated_keywords)` — a nested loop over *all* `unrelated_keywords` rather than the keyword that actually matched `title_clean`. It also blocks cybersecurity candidates from `"penetration tester"`, `"bug bounty"`, and `"offensive security"` roles.
  2. `filtering.py:L200-203` uses `r'\b' + r'\b.*?\b'.join(tokens) + r'\b'` across the entire `title_clean`, matching across `|`, `;`, `•` delimiters and unlimited intervening words.
  3. `resolve_allowed_roles` stores roles in an unordered `set()`, so `worker.py:36` (`search_roles[:4]`) picks arbitrary non-deterministic roles (and skill tags like `"Reporting"`) on every run.
- **Proposed Fix:**
  1. In `matches_job_role`: check only the *matched* `kw` against `allowed_roles`, and only apply the offensive-security block when the client's `allowed_roles` are not security-related.
  2. Restrict Step 2 multi-word matching to run per delimiter-separated segment (`re.split(r'[\|;•]', title_raw)`) with a bounded word gap, matching `is_inverted_token_match`.
  3. Replace `allowed = set()` in `resolve_allowed_roles` with ordered deduplication (`list(dict.fromkeys(...))`), keeping primary role first, then explicit client alternates, then `role_data` alternates.
- **Verification:** Add tests in `test_filtering.py` for cross-pipe false positives in Step 2, security candidate pentest titles, and deterministic ordering of `resolve_allowed_roles`.

---

## Batch 2: Issues #6 – #10 (Details & Proposed Fixes)

### 6. `SENIORITY_LEAD_REGEX` blocks `Product Manager` / `Project Manager` under 5 years experience
- **Files:** `filtering.py` (L232–235, L249–287)
- **Root Cause:** `SENIORITY_LEAD_REGEX` includes the bare word `manager` (`\b(lead|team\s+lead|tech\s+lead|manager|engineering\s+manager)\b`). Any client with `< 5.0` years experience whose target role is `"Product Manager"` or `"Project Manager"` has every matching job rejected by `is_seniority_compatible`. Additionally, the docstring (L260) says Senior requires `2.5` years while the code (L284) checks `< 4.0`.
- **Proposed Fix:**
  1. Do not reject `manager` when the client's own target/allowed roles include `"manager"` (e.g., Product Manager, Project Manager, Program Manager), or restrict the seniority gate to leadership prefixes (`engineering manager`, `it manager`, `team lead`, `tech lead`, `lead`).
  2. Update the `is_seniority_compatible` docstring to match the `4.0` year Senior threshold.
- **Verification:** Add unit tests in `test_filtering.py` for a 3-year `"Product Manager"` and `"Project Manager"` passing `is_seniority_compatible`, while `"Engineering Manager"` and `"Lead Software Engineer"` still require `>= 5.0` years.

---

### 7. `api_client.py` crashes on `null` fields, flips `"No"` sponsorship to `"yes"`, and sends uncleaned role strings
- **Files:** `api_client.py` (L59–189), `worker.py` (L11–36)
- **Root Cause:**
  1. `exclude_companies` (L103–114): if the API returns `null` (`None`) or a JSON `list`, `.startswith("[")` and `.split(",")` raise `AttributeError` and crash `process_client`.
  2. `location_preferences` (L137): omitted the `or []` fallback present on L90, so `null` crashes with `TypeError: 'NoneType' object is not iterable`.
  3. `sponsorship` (L188): `"yes" if sponsorship else "no"` evaluates any non-empty string such as `"No"` or `"false"` as `True` -> `"yes"`.
  4. `zip_country` (L127): sets `country` to raw zip codes like `"90210"`.
  5. `work_preferences` (L93–101): does not normalize `"Remote Only"` or `"Work from home"` to `"remote"`.
  6. `role` / `alternate_roles` (L59–75) are passed verbatim to `build_search_roles` without stripping `(citizen/h4ead)`, `(4years)`, `for Ireland`, or splitting concatenated multi-title strings.
- **Proposed Fix:**
  1. Safely handle `None`, `list`, and `str` for `exclude_companies` and `location_preferences`.
  2. Parse `sponsorship` explicitly (`str(val).strip().lower() in {"yes", "true", "1"}` when string, `bool(val)` otherwise).
  3. Ignore numeric-only `zip_country` values so zip codes never become `country`.
  4. Normalize `"remote only"`, `"wfh"`, `"work from home"` in `work_preferences` to `"remote"`.
  5. Clean role strings (strip `(visa)`/`(years)`/`for <country>`) and split multi-title strings before building `search_roles`.
- **Verification:** Add unit tests in `test_filtering.py` for `null` fields, `"sponsorship": "No"`, `"zip_or_country": "90210"`, and `"Data Engineer (citizen/h4ead)"`.

---

### 8. `client_prefs` is hardcoded to `"na"` + circular import with `scripts/process_clients_csv.py`
- **Files:** `filtering.py` (L563, L584, L655), `scripts/process_clients_csv.py` (L67–96), `api_client.py`
- **Root Cause:** `filter_jobs_for_client` hardcodes `client_prefs = "na"`, disabling custom client preference filtering (`"avoid architect"`, `"apply only to ..."`), and imports `matches_preferences` from `scripts/process_clients_csv.py` (which imports `filtering.py`), creating a circular dependency.
- **Proposed Fix:**
  1. Move `matches_preferences` into `filtering.py` to break the circular import.
  2. Extract `client_preferences` from `additional_information` in `api_client.py` (if present, else `""`) and read `requirements.get("client_preferences", "")` in `filter_jobs_for_client`.
- **Verification:** Add unit tests in `test_filtering.py` for `matches_preferences` via `filter_jobs_for_client`.

---

### 9. Per-job headless Playwright launches inside a 10-thread pool
- **Files:** `jobspy_enhanced/dice/__init__.py` (L222–223, L231–232, L240–241, L414–472)
- **Root Cause:** `_fetch_job_details` calls `_enrich_with_headless` whenever *any* of `compensation`, `experience`, or `employment_type` is missing. Most job descriptions omit salary or explicit experience text, so when `playwright` is installed, up to 10 threads simultaneously launch full Chromium browsers per job (risking OOM and timeouts on Render). When `playwright` is not installed (it is absent from `requirements.txt`), missing `employment_type` stays `None` and gets rejected.
- **Proposed Fix (Updated per User Decision):**
  1. Split `_fetch_job_details` into a **two-stage pipeline**:
     - **Stage 1 (Fast HTTP):** Fetch all 20 job detail pages on the search page using `requests` (thread-local sessions) and parse `__NEXT_DATA__`, JSON-LD, and HTML.
     - **Stage 2 (Single-browser async Playwright batch):** Collect only jobs from Stage 1 still missing `compensation`, `experience`, or `employment_type`. Launch **1** Chromium instance (`async_playwright`) with **1** `BrowserContext`, cap concurrency at `asyncio.Semaphore(4)` (up to 4 tabs), and block `image`, `stylesheet`, `font`, and `media` routes via `page.route("**/*", ...)`.
  2. Close each tab after extracting `page.content()` and close the browser once per batch. Keep a graceful fallback (log once and skip Stage 2) if `playwright` or Chromium is not installed.
  3. Add `playwright` to `requirements.txt` if Stage 2 is enabled on Render (requires >= 1–2 GB worker RAM and `playwright install chromium` in build).
- **Verification:** Unit-test Stage 1 -> Stage 2 batching with a mocked browser/context verifying at most 1 browser launch per batch and graceful skip when Playwright is unavailable.

---

### 10. Thread-unsafe shared `requests.Session` and `self.seen_urls` across 10 worker threads
- **Files:** `jobspy_enhanced/dice/__init__.py` (L38–48, L180–195)
- **Root Cause:** `self.session` (`RequestsRotating` -> `requests.Session`) and `self.seen_urls` are shared across 10 threads in `_scrape_page` (`ThreadPoolExecutor`) without locks. Concurrent `session.get()` mutates cookies and `self.proxies` unsafely, `self.seen_urls` check-then-add races across threads, `self.seen_urls` never clears across `.scrape()` calls if a `Dice` instance is reused, and `has_retry=False` drops entire pages on transient `429`/`503` errors.
- **Proposed Fix:**
  1. Deduplicate `ids_to_fetch` against `self.seen_urls` under a `threading.Lock()` (or before submitting to the executor), and reset `seen_urls` per `scrape()` call when appropriate.
  2. Use `threading.local()` to give each worker thread its own `RequestsRotating` (`requests.Session`) configured with `has_retry=True` (automatic backoff on `429`/`5xx`), headers, proxies, and `ca_cert`.
- **Verification:** Unit-test concurrent `_fetch_job_details` calls confirming thread-local sessions, `has_retry=True` configuration, and race-free `seen_urls` deduplication.
