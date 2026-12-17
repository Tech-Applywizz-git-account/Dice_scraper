import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from filtering import filter_jobs_for_client


NOW = datetime.now(timezone.utc)


def job(**changes):
    location = SimpleNamespace(city="Dallas", state="TX", country="USA")
    location.display_location = lambda: "Dallas, TX, USA"
    values = dict(job_url="https://www.dice.com/job-detail/test", title="Data Analyst",
                  company_name="Acme", location=location, experience="3 years",
                  employment_type="Full Time", job_type=[], description="",
                  is_remote=False, is_easy_apply=True,
                  posted_at=(NOW - timedelta(hours=2)).isoformat())
    values.update(changes)
    return SimpleNamespace(**values)


def client(**changes):
    values = dict(role="Data Analyst", alternate_roles="", experience=3,
                  experience_raw="3", locations=["Texas"], country="United States",
                  work_preference="all", sponsorship="no", exclude_companies=[])
    values.update(changes)
    return values


class MatchingPolicyTests(unittest.TestCase):
    def decision(self, posting, requirements=None):
        reasons = {}
        accepted = filter_jobs_for_client([posting], requirements or client(), reasons)
        return bool(accepted), reasons.get(posting.job_url)

    def test_experience_intervals_and_missing(self):
        for stated in ("2+ years", "4+ years", "0-2 years", "4-6 years"):
            self.assertTrue(self.decision(job(experience=stated))[0], stated)
        for stated in ("5+ years", "6-8 years", None):
            self.assertFalse(self.decision(job(experience=stated))[0], stated)

    def test_stated_experience_decides_regardless_of_title_seniority(self):
        titles = (
            "Data Analyst", "Senior Data Analyst", "Lead Data Analyst",
            "Principal Data Analyst", "Staff Data Analyst", "Data Analyst Manager",
        )
        for title in titles:
            with self.subTest(title=title):
                self.assertEqual(self.decision(job(title=title, experience="3 years")),
                                 (True, "accepted"))
                self.assertEqual(self.decision(job(title=title, experience="6 years")),
                                 (False, "experience"))
                self.assertEqual(self.decision(job(title=title, experience=None)),
                                 (False, "experience"))

    def test_description_experience_is_used_when_structured_field_is_missing(self):
        posting = job(title="Principal Data Analyst", experience=None,
                      description="Requires 3 years of data analysis experience.")
        self.assertEqual(self.decision(posting), (True, "accepted"))

    def test_required_metadata(self):
        self.assertEqual(self.decision(job(is_easy_apply=None)), (False, "easy_apply"))
        self.assertEqual(self.decision(job(posted_at=None)), (False, "posted_at"))
        self.assertEqual(self.decision(job(posted_at=(NOW - timedelta(hours=74)).isoformat())), (False, "posted_at"))
        self.assertEqual(self.decision(job(employment_type=None)), (False, "employment_type"))

    def test_employment(self):
        self.assertTrue(self.decision(job(employment_type="W2 Contract"))[0])
        self.assertFalse(self.decision(job(employment_type="Contract"))[0])
        self.assertFalse(self.decision(job(employment_type="Internship"))[0])

    def test_full_time_badge_conflicting_with_fixed_term_description(self):
        description = "Duration: 1/1-6/30/2027 plus extension"
        self.assertEqual(self.decision(job(description=description)), (False, "employment_type"))
        self.assertTrue(self.decision(job(description=description, employment_type="W2 Contract"))[0])
        self.assertTrue(self.decision(job(description="Manage vendor contracts and agreements."))[0])

    def test_sponsorship_and_company(self):
        self.assertEqual(self.decision(job(), client(sponsorship="yes")), (False, "sponsorship"))
        self.assertTrue(self.decision(job(description="Willing to sponsor"), client(sponsorship="yes"))[0])
        self.assertEqual(self.decision(job(company_name=None), client(exclude_companies=["Acme"])), (False, "company"))

    def test_missing_optional_salary_never_starts_nested_headless(self):
        from jobspy_enhanced.dice import Dice

        scraper = Dice.__new__(Dice)
        scraper.enable_headless_enrichment = False
        calls = []
        scraper._enrich_with_headless = lambda *_: calls.append(True)
        posting = job(compensation=None, experience="3 years", employment_type="Full Time")
        scraper._maybe_enrich_required_fields(posting, posting.job_url)
        self.assertEqual(calls, [])
        scraper.enable_headless_enrichment = True
        scraper._maybe_enrich_required_fields(posting, posting.job_url)
        self.assertEqual(calls, [])

    def test_client_parser_preserves_explicit_us_preferences(self):
        from api_client import extract_client_requirements

        payload = {
            "client": {"applywizz_id": "TEST", "country": "Canada",
                       "location_preferences": ["Toronto", "Texas", "Austin, TX"],
                       "sponsorship": "no"},
            "additional_information": {"state_of_residence": "Toronto", "experience": "3",
                                       "exclude_companies": "Acme, Example Co",
                                       "willing_to_relocate": True},
        }
        parsed = extract_client_requirements(payload)
        self.assertEqual(parsed["locations"], ["Texas", "Austin, TX"])
        self.assertEqual(parsed["client_country"], "Canada")
        self.assertEqual(parsed["exclude_companies"], ["Acme", "Example Co"])

    def test_dice_internal_wizard_is_easy_apply_evidence(self):
        from bs4 import BeautifulSoup
        from jobspy_enhanced.dice import Dice
        from jobspy_enhanced.model import JobPost, Location

        scraper = Dice.__new__(Dice)
        job_id = "40a967a6-578b-496c-967a-c6731a32edd8"
        html = (f'<a href="/dashboard/login?redirectUrl=%2Fjob-applications%2F{job_id}%2Fwizard">'
                'Apply Now</a><script>"applyType":"Internal"</script>')
        posting = JobPost(title="Data Analyst", company_name="Acme", job_url="https://www.dice.com/job-detail/1",
                          location=Location(city="Dallas", state="TX", country="USA"))
        scraper._apply_w2_c2c_and_link(posting, BeautifulSoup(html, "html.parser"), html, job_id)
        self.assertTrue(posting.is_easy_apply)



if __name__ == "__main__":
    unittest.main()
