"""Offline contract checks for the Dice search adapter."""

import importlib.util
import io
import csv
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
SUBJECT = ROOT / "dice_search.py"


def load_search_module():
    package = ModuleType("jobspy_enhanced")
    package.__path__ = []
    dice = ModuleType("jobspy_enhanced.dice")
    model = ModuleType("jobspy_enhanced.model")
    config = ModuleType("config")

    class Country:
        USA = "usa"

        @staticmethod
        def from_string(value):
            if value == "Atlantis":
                raise ValueError(value)
            return value.lower()

    class Site:
        DICE = "dice"

    class ScraperInput:
        def __init__(self, **kwargs):
            self.values = kwargs

    class Dice:
        calls = []

        def scrape(self, scraper_input):
            self.calls.append(scraper_input)
            return SimpleNamespace(jobs=[SimpleNamespace(job_url="https://example.test/job")])

    package.dice = dice
    dice.Dice = Dice
    model.ScraperInput = ScraperInput
    model.Site = Site
    model.Country = Country
    model.JobPost = type("JobPost", (), {})
    model.JobType = type("JobType", (), {})
    config.HOURS_OLD = 72
    config.MAX_JOBS_PER_SEARCH = 30

    modules = {
        "jobspy_enhanced": package,
        "jobspy_enhanced.dice": dice,
        "jobspy_enhanced.model": model,
        "config": config,
    }
    with patch.dict(sys.modules, modules):
        spec = importlib.util.spec_from_file_location("dice_search_contract_subject", SUBJECT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module, Dice


class DiceSearchContractTests(unittest.TestCase):
    def test_search_arguments_and_cache(self):
        module, dice = load_search_module()
        first = module.get_jobs_from_dice("Data Analyst", "Texas", "United States")
        second = module.get_jobs_from_dice("Data Analyst", "Texas", "United States")

        self.assertIs(first, second)
        self.assertEqual(len(dice.calls), 1)
        self.assertEqual(dice.calls[0].values, {
            "site_type": ["dice"],
            "search_term": "Data Analyst",
            "location": "Texas",
            "country": "united states",
            "results_wanted": 30,
            "hours_old": 72,
            "easy_apply": True,
            "job_type": None,
        })
        self.assertEqual(module.get_jobs_from_dice("", "Texas", "United States"), [])
        self.assertEqual(len(dice.calls), 1)

    def test_invalid_country_falls_back_to_usa(self):
        module, dice = load_search_module()
        module.get_jobs_from_dice("Data Analyst", "", "Atlantis")
        self.assertEqual(dice.calls[0].values["country"], "usa")
        self.assertEqual(dice.calls[0].values["location"], "Atlantis")

    def test_scrape_failure_returns_empty_result(self):
        module, dice = load_search_module()

        def fail(self, scraper_input):
            raise RuntimeError("Data Analyst in Texas failed")

        dice.scrape = fail
        output = io.StringIO()
        with redirect_stdout(output):
            result = module.get_jobs_from_dice("Data Analyst", "Texas", "United States")
        self.assertEqual(result, [])
        self.assertEqual(module.DICE_CACHE, {})
        self.assertIn("RuntimeError", output.getvalue())
        self.assertNotIn("Data Analyst", output.getvalue())
        self.assertNotIn("Texas", output.getvalue())


class CsvCommandContractTests(unittest.TestCase):
    def test_csv_command_keeps_columns_and_writes_under_local_data(self):
        search = ModuleType("dice_search")
        filtering = ModuleType("filtering")
        calls = []
        posting = SimpleNamespace(
            job_url="https://example.test/job", title="Data Analyst", company_name="Example Co"
        )

        def get_jobs_from_dice(role, location, country):
            calls.append((role, location, country))
            return [posting]

        search.get_jobs_from_dice = get_jobs_from_dice
        filtering.filter_jobs_for_client = lambda jobs, requirements: jobs
        with patch.dict(sys.modules, {"dice_search": search, "filtering": filtering}):
            path = ROOT / "scripts" / "process_clients_csv.py"
            spec = importlib.util.spec_from_file_location("csv_contract_subject", path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)

        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "clients.csv"
            with source.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=[
                    "APW ID", "Target Job Role", "Location", "Country", "Experience (years)"
                ])
                writer.writeheader()
                writer.writerow({
                    "APW ID": "AWL-TEST", "Target Job Role": "Data Analyst",
                    "Location": "Texas", "Country": "United States", "Experience (years)": "3"
                })
            original_dir = Path.cwd()
            try:
                os.chdir(directory)
                output = io.StringIO()
                with redirect_stdout(output):
                    module.process_clients(str(source), test_mode=True)
            finally:
                os.chdir(original_dir)

            target = Path(directory) / "local-data" / "output" / "final_results_test.csv"
            with target.open("r", encoding="utf-8", newline="") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(calls, [("Data Analyst", "Texas", "United States")])
            self.assertEqual(len(rows), 1)
            self.assertEqual(list(rows[0]), [
                "AWL-ID", "CLIENT NAME", "EMAIL", "DICE JOB LINKS",
                "DICE JOB URL TITLE", "DICE JOB URL COMPANY"
            ])
            self.assertEqual(rows[0]["DICE JOB LINKS"], posting.job_url)
            self.assertNotIn("AWL-TEST", output.getvalue())
            self.assertNotIn("Data Analyst", output.getvalue())
            self.assertNotIn("Texas", output.getvalue())

    def test_empty_scrape_is_not_cached(self):
        import dice_search

        dice_search.DICE_CACHE.clear()
        responses = [SimpleNamespace(jobs=[]), SimpleNamespace(jobs=[SimpleNamespace(job_url="https://example.test/1")])]

        class FakeDice:
            def scrape(self, _scraper_input):
                return responses.pop(0)

        with patch.object(dice_search.jobspy_enhanced.dice, "Dice", FakeDice):
            first = dice_search.get_jobs_from_dice("Data Analyst", "Texas", "United States")
            second = dice_search.get_jobs_from_dice("Data Analyst", "Texas", "United States")

        self.assertEqual(first, [])
        self.assertEqual(len(second), 1)
        dice_search.DICE_CACHE.clear()


if __name__ == "__main__":
    unittest.main()
