# ApplyWizz Dice scraper

This service finds Dice jobs for active ApplyWizz clients. Each stored match belongs to one `applywizz_id` and one job URL. It uses the ApplyWizz APIs for client requirements and PostgreSQL hosted in AWS for matched jobs.

## Production flow

`render.yaml` defines a daily cron job and an RQ worker. The cron job runs `scheduler.py`, fetches active client IDs, and queues one task per client. The worker runs `worker.process_client` for each task. It gets client requirements from `api_client.py`, searches Dice through `dice_search.py` and `jobspy_enhanced/dice/`, applies `filtering.py`, and writes accepted matches through `database.py`.

The cron schedule is `0 19 * * 0-4`, at 19:00 UTC Sunday through Thursday. The scheduler does not scrape jobs or change the database schema. The production `public.dice_scraped_jobs` table and its unique `(url, applywizz_id)` constraint must exist before deployment.

## Setup

Use Python 3.10 or newer. Install production dependencies with:

```sh
python -m pip install -r requirements.txt
```

Set `REDIS_URL` and `DATABASE_URL` for both Render services. The ApplyWizz API URLs have defaults in `config.py` and can be overridden with `ACTIVE_CLIENTS_URL`, `CLIENT_DETAILS_URL`, and `JOB_ROLES_URL`. See `.env.example` for local configuration. Keep real credentials out of Git.

## Local checks

Run the offline tests with:

```sh
python -m pip install playwright
python -m unittest discover -s tests -q
python -m unittest test_filtering -q
```

The test suite imports Playwright for the optional dry-run tool. These commands do not call the live ApplyWizz API or write to PostgreSQL.

To run a manual worker scrape without Redis or database writes:

```sh
python worker.py --test-mode --limit 5
```

The worker writes `local-data/output/test_results_clients.csv` by default. This ignored local CSV keeps the client columns used for testing. Keep it local.

The separate CSV client command accepts an input file:

```sh
python -m scripts.process_clients_csv INPUT.csv
```

It writes `local-data/output/final_results.csv` by default. Use `--test-mode` for the first five input clients or `--output PATH` for another local path. `local-data/` is ignored by Git because these files may contain client details.

Manual audit and dry-run tools live in `scripts/` and in the root-level `live_dry_run.py`, `matching_report.py`, and `run_contract_test.py`. They are not part of the scheduled service.
