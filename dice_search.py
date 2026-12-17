"""Dice search used by the ApplyWizz worker and local scripts."""

from typing import List

import jobspy_enhanced.dice
from jobspy_enhanced.model import Country, JobPost, ScraperInput, Site


DICE_CACHE = {}


def get_jobs_from_dice(search_term: str, location: str, country_str: str) -> List[JobPost]:
    if not search_term:
        return []

    cache_key = (search_term, location, country_str)
    if cache_key in DICE_CACHE:
        return DICE_CACHE[cache_key]

    try:
        country_enum = Country.from_string(country_str) if country_str and str(country_str).strip() else Country.USA
    except ValueError:
        country_enum = Country.USA

    try:
        from config import HOURS_OLD, MAX_JOBS_PER_SEARCH
        hours = HOURS_OLD
        results_wanted = MAX_JOBS_PER_SEARCH
    except Exception:
        hours = 72
        results_wanted = 30

    default_loc = country_str if country_str and str(country_str).strip() else "United States"
    target_loc = location if location and str(location).strip() else default_loc

    scraper_input = ScraperInput(
        site_type=[Site.DICE],
        search_term=search_term,
        location=target_loc,
        country=country_enum,
        results_wanted=results_wanted,
        hours_old=hours,
        easy_apply=True,
        job_type=None
    )

    scraper = jobspy_enhanced.dice.Dice()
    try:
        job_response = scraper.scrape(scraper_input)
        jobs = job_response.jobs
        if jobs:
            DICE_CACHE[cache_key] = jobs
        return jobs
    except Exception as e:
        print(f"Dice scrape failed ({type(e).__name__})")
        return []
