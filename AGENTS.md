# Dice scraper working contract

This service finds Dice postings for active ApplyWizz clients. A match belongs to one `applywizz_id` and one job URL. Candidate details are personal data. Keep them out of logs, fixtures, and reports.

## Live path

- `scheduler.py` gets active IDs and enqueues `worker.process_client` through Redis.
- `api_client.py` fetches each client's details and job-role metadata from ApplyWizz APIs. The scraper does not read the candidate tables directly.
- `worker.py` builds role and location searches, calls `dice_search.get_jobs_from_dice`, filters the returned jobs, and writes matched rows.
- `filtering.py` decides whether a posting meets a client's requirements. `database.py` writes `public.dice_scraped_jobs`, keyed by `(url, applywizz_id)`.

## Requirements to preserve

- Derive roles, locations, work mode, experience, sponsorship, company exclusions, and client preferences from the current client record. Treat missing or malformed fields explicitly; do not invent a preference.
- Keep search scope separate from match eligibility. A broad search must not turn a specific location or role preference into a broad match.
- A match must be traceable to the client ID, job URL, source search, and the requirements used to decide it. The same URL may legitimately match more than one client.
- Handle uncertain job fields deliberately. Do not silently claim that missing remote, employment, experience, or sponsorship data satisfies a requirement.
- Preserve existing rows and any human review decisions during cleanup. First measure suspect rows, then review examples and migration criteria before changing production data.

## Change checks

- Use representative client payloads and Dice job fixtures. Cover remote and hybrid work, narrow locations, role alternatives, employment types, sponsorship, and malformed API fields.
- Compare accepted and rejected job sets before and after filter changes. Explain any changed matches.
- Check the actual `dice_scraped_jobs` schema before writing migrations. The legacy `dice_jobs` table definition was separate from the production match-table schema.
- Keep live API and database calls out of unit tests. Test database changes against a disposable database before production use.
