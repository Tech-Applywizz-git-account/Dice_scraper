import sys
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from live_dry_run import choose_search, dice_search_url, run, search_ids, select_random_clients


class LiveDryRunTests(unittest.TestCase):
    def test_search_is_bounded_to_us_and_recent(self):
        query = parse_qs(urlsplit(dice_search_url("Data Analyst", "Texas")).query)
        self.assertEqual(query["q"], ["Data Analyst"])
        self.assertEqual(query["location"], ["Texas"])
        self.assertEqual(query["countryCode"], ["US"])
        self.assertEqual(query["pageSize"], ["20"])
        self.assertEqual(query["page"], ["1"])
        self.assertEqual(query["filters.postedDate"], ["THREE"])
        self.assertEqual(query["filters.easyApply"], ["true"])

    def test_location_selection_does_not_expand_non_us_preferences(self):
        self.assertEqual(choose_search({"role": "Data Analyst", "locations": ["Texas"]}),
                         ("Data Analyst", "Texas"))
        self.assertEqual(choose_search({"role": "Data Analyst", "locations": ["Canada", "Connecticut"]}),
                         ("Data Analyst", "Connecticut"))
        self.assertEqual(choose_search({"role": "Data Analyst", "locations": ["Canada"]}),
                         ("Data Analyst", None))
        self.assertNotIn("database", sys.modules)

    def test_random_sample_fills_from_us_eligible_clients(self):
        order = ["non_us", "us1", "us2", "us3"]
        payloads = {
            "non_us": {"client": {"location_preferences": ["Canada"]},
                       "additional_information": {"role": "Analyst"}},
            **{f"us{i}": {"client": {"location_preferences": ["Texas"]},
                           "additional_information": {"role": f"Role {i}"}}
               for i in range(1, 4)},
        }

        class FakeRandom:
            def sample(self, population, count):
                return order

        def details_fetch(url):
            client_id = parse_qs(urlsplit(url).query)["applywizz_id"][0]
            return payloads[client_id]

        with patch("live_dry_run.random.SystemRandom", return_value=FakeRandom()):
            selected, screened = select_random_clients(list(payloads), 3, details_fetch)
        self.assertEqual([row[0] for row in selected], ["us1", "us2", "us3"])
        self.assertEqual(screened, 4)

    def test_rejects_unbounded_run_before_network(self):
        with self.assertRaises(ValueError):
            run("/tmp/unused.csv", client_limit=6)
        with self.assertRaises(ValueError):
            run("/tmp/unused.csv", job_limit=31)

    def test_search_extracts_unique_bounded_job_ids(self):
        first = "11111111-1111-1111-1111-111111111111"
        second = "22222222-2222-2222-2222-222222222222"

        class Links:
            first = None

            def wait_for(self, timeout):
                pass

            def evaluate_all(self, script):
                return [f"https://www.dice.com/job-detail/{first}",
                        f"https://www.dice.com/job-detail/{first}?x=1",
                        f"https://www.dice.com/job-detail/{second}"]

        Links.first = Links()

        class Page:
            def __init__(self):
                self.url = dice_search_url("Data Analyst", "Texas")
                self.actions = []

            def goto(self, url, wait_until, timeout):
                return type("Response", (), {"status": 200})()

            def get_by_role(self, role, name):
                parent = self
                class Control:
                    def wait_for(self, timeout):
                        parent.actions.append((role, "wait"))
                return Control()

            def locator(self, selector):
                return Links()

        page = Page()
        self.assertEqual(search_ids(page, "Data Analyst", "Texas", 2), [first, second])
        self.assertEqual(page.actions, [("button", "wait")])


if __name__ == "__main__":
    unittest.main()
