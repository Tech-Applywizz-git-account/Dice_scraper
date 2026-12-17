import re
import math
import itertools
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any, Optional, Set, Tuple

# US States mapping: 2-letter postal code <-> full lowercase state name
US_STATES = {
    'al': 'alabama', 'ak': 'alaska', 'az': 'arizona', 'ar': 'arkansas', 'ca': 'california',
    'co': 'colorado', 'ct': 'connecticut', 'de': 'delaware', 'fl': 'florida', 'ga': 'georgia',
    'hi': 'hawaii', 'id': 'idaho', 'il': 'illinois', 'in': 'indiana', 'ia': 'iowa',
    'ks': 'kansas', 'ky': 'kentucky', 'la': 'louisiana', 'me': 'maine', 'md': 'maryland',
    'ma': 'massachusetts', 'mi': 'michigan', 'mn': 'minnesota', 'ms': 'mississippi', 'mo': 'missouri',
    'mt': 'montana', 'ne': 'nebraska', 'nv': 'nevada', 'nh': 'new hampshire', 'nj': 'new jersey',
    'nm': 'new mexico', 'ny': 'new york', 'nc': 'north carolina', 'nd': 'north dakota', 'oh': 'ohio',
    'ok': 'oklahoma', 'or': 'oregon', 'pa': 'pennsylvania', 'ri': 'rhode island', 'sc': 'south carolina',
    'sd': 'south dakota', 'tn': 'tennessee', 'tx': 'texas', 'ut': 'utah', 'vt': 'vermont',
    'va': 'virginia', 'wa': 'washington', 'wv': 'west virginia', 'wi': 'wisconsin', 'wy': 'wyoming',
    'dc': 'district of columbia'
}
US_STATE_NAMES = {v: k for k, v in US_STATES.items()}


def extract_state_from_location(raw: str) -> Optional[str]:
    """
    Extracts canonical full state name (e.g. 'Texas', 'Connecticut') from:
    - 'City, ST' (e.g. 'San Antonio, TX' -> 'Texas')
    - 'City, State' (e.g. 'West Haven, Connecticut' -> 'Connecticut')
    - 'State' or 'ST' (e.g. 'Colorado' -> 'Colorado', 'TX' -> 'Texas')
    """
    raw = str(raw or '').strip()
    if not raw or raw.lower() in ['na', 'none', 'null', 'no', 'n/a']:
        return None
    m = re.search(r',\s*([A-Za-z\s]+)$', raw)
    if m:
        st_part = m.group(1).strip().lower()
        if st_part in US_STATES:
            return US_STATES[st_part].title()
        elif st_part in US_STATE_NAMES:
            return st_part.title()
    raw_lower = raw.lower()
    if raw_lower in US_STATE_NAMES:
        return raw.title()
    if raw_lower in US_STATES:
        return US_STATES[raw_lower].title()
    return None


def clean_role_name(role: str) -> str:
    """Removes country/visa suffixes like 'for UK', 'for Canada', '(citizen/h4ead)'."""
    if not role:
        return ""
    r = str(role).replace('_', ' ')
    r = re.sub(r'\s+for\s+[a-zA-Z\s]+', '', r, flags=re.IGNORECASE)
    r = re.sub(r'\(.*?\)', '', r)
    return r.strip().lower()


def resolve_allowed_roles(role: str, alternate_roles: Any, role_data: Optional[List[Dict[str, Any]]] = None, country: str = "United States") -> List[str]:
    """
    Combines primary role, client alternate roles, and metadata from get_job_roles()
    into a comprehensive, normalized list of allowed job roles for the client's domain.
    Prioritizes exact role matches from role_data to prevent domain pollution.
    """
    allowed = set()
    
    primary_clean = clean_role_name(role)
    if primary_clean:
        allowed.add(primary_clean)
        
    # Add client alternate roles from profile
    if alternate_roles:
        if isinstance(alternate_roles, str) and alternate_roles.strip().lower() != 'na':
            for alt in alternate_roles.split(','):
                alt_clean = clean_role_name(alt)
                if alt_clean:
                    allowed.add(alt_clean)
        elif isinstance(alternate_roles, list):
            for alt in alternate_roles:
                alt_clean = clean_role_name(str(alt))
                if alt_clean and alt_clean != 'na':
                    allowed.add(alt_clean)
                    
    # Lookup in role_data metadata from get_job_roles() (https://dashboard.apply-wizz.com/job-roles/)
    if role_data and primary_clean:
        exact_matches = []
        country_matches = []
        
        # 1. Exact match pass (with country & internship isolation)
        for entry in role_data:
            raw_name = entry.get('name', '')
            c_name = clean_role_name(raw_name)
            if c_name == primary_clean:
                is_intern = 'intern' in raw_name.lower() and 'intern' not in primary_clean
                if is_intern:
                    continue
                has_other_country = any(
                    f'for {c}' in raw_name.lower() 
                    for c in ['uk', 'ireland', 'canada', 'india', 'australia'] 
                    if c not in country.lower()
                )
                if not has_other_country:
                    exact_matches.append(entry)
                else:
                    country_matches.append(entry)
                    
        chosen = exact_matches if exact_matches else country_matches
        
        # 2. Fallback to substring matching only if no exact match exists
        if not chosen:
            for entry in role_data:
                raw_name = entry.get('name', '')
                c_name = clean_role_name(raw_name)
                if 'intern' in raw_name.lower() and 'intern' not in primary_clean:
                    continue
                if primary_clean in c_name or c_name in primary_clean:
                    chosen.append(entry)

        for entry in chosen:
            alt_str = entry.get('alternate_roles') or ''
            if alt_str and str(alt_str).strip().lower() != 'na':
                for alt in str(alt_str).split(','):
                    alt_clean = clean_role_name(alt)
                    if alt_clean:
                        allowed.add(alt_clean)

    return [r for r in allowed if r]


def is_inverted_token_match(tokens: List[str], title_raw: str, max_word_distance: int = 4) -> bool:
    """
    Validates inverted-order token matching within realistic boundaries:
    1. If title contains major separators ('|', ';', '•'), all tokens must reside in the SAME segment.
    2. The span between tokens must not exceed max_word_distance.
    Prevents false positives like matching 'AI Engineer' across
    'Security Engineer Offensive Security | Bug Bounty | Penetration Testing | AI Security'.
    """
    if not tokens or not title_raw:
        return False
        
    title_clean = re.sub(r'[^\w\s\+\#\.]', ' ', title_raw.lower())
    if not all(re.search(r'\b' + re.escape(t) + r'\b', title_clean) for t in tokens):
        return False

    # Check segments separated by major delimiters
    major_segments = [s.strip() for s in re.split(r'[\|;•]', title_raw) if s.strip()]
    for seg in major_segments:
        seg_clean = re.sub(r'[^\w\s\+\#\.]', ' ', seg.lower())
        words = [w for w in re.split(r'\s+', seg_clean.strip()) if w]
        indices = {t: [i for i, w in enumerate(words) if w == t] for t in tokens}
        if all(indices.values()):
            for combo in itertools.product(*[indices[t] for t in tokens]):
                if max(combo) - min(combo) <= len(tokens) + max_word_distance:
                    return True

    # If title has no major delimiters, check proximity across the entire title
    if not re.search(r'[\|;•]', title_raw):
        words = [w for w in re.split(r'\s+', title_clean.strip()) if w]
        indices = {t: [i for i, w in enumerate(words) if w == t] for t in tokens}
        if all(indices.values()):
            for combo in itertools.product(*[indices[t] for t in tokens]):
                if max(combo) - min(combo) <= len(tokens) + max_word_distance:
                    return True

    return False


def matches_job_role(job_title: str, allowed_roles: List[str]) -> bool:
    """
    Checks if job_title matches any of the client's allowed domain roles.
    Rejects domain mismatches (e.g. Software Engineer for Network Engineer).
    """
    if not allowed_roles:
        return True
        
    title_lower = (job_title or "").lower()
    title_clean = re.sub(r'[^\w\s\+\#\.]', ' ', title_lower)
    
    # Generic rejection for obvious non-technical or offensive security roles unless specifically in allowed roles
    unrelated_keywords = [
        "recruiter", "talent acquisition", "account executive", "account manager",
        "penetration tester", "penetration testing", "bug bounty", "offensive security", "ethical hacker"
    ]
    if any(re.search(r'\b' + re.escape(kw) + r'\b', title_clean) for kw in unrelated_keywords):
        if not any(kw in role for role in allowed_roles for kw in unrelated_keywords):
            return False
            
    for role in allowed_roles:
        role_clean = re.sub(r'[^\w\s\+\#\.]', ' ', role.lower()).strip()
        if not role_clean:
            continue
            
        # 1. Exact phrase match with word boundaries
        # e.g., 'network engineer' matches 'Senior Network Engineer', 'Network Engineer II'
        if re.search(r'\b' + re.escape(role_clean) + r'\b', title_clean):
            return True
            
        # 2. Match multi-word roles with intermediate specialization words
        # e.g., 'network engineer' matches 'Network Security Engineer', 'Network Systems Engineer'
        tokens = role_clean.split()
        if len(tokens) >= 2:
            pattern = r'\b' + r'\b.*?\b'.join([re.escape(t) for t in tokens]) + r'\b'
            if re.search(pattern, title_clean):
                return True
                
        # 3. Special handling for tech keywords like '.net', 'devops', 'full stack'
        if role_clean in ['net', '.net', 'dotnet']:
            if re.search(r'\b(\.net|dotnet|c\#)\b', title_lower):
                return True
        elif role_clean == 'full stack':
            if re.search(r'\bfull[\s\-_/]*stack\b', title_lower):
                return True
                
        # 4. Match all tokens in close proximity (handles inverted titles like 'Engineer - Network Security', 'ITS Sr Engineer / IS Network')
        # Tokens must not span across pipe/bullet delimiters, and must be within a close word window
        if len(tokens) >= 2 and all(re.search(r'\b' + re.escape(t) + r'\b', title_clean) for t in tokens):
            if is_inverted_token_match(tokens, job_title):
                return True
            
    return False


def matches_employment_type(job: Any, client_exp: float = 0.0) -> Tuple[bool, str]:
    """
    Accept an explicit full-time or W2 contract type. Reject other contracts,
    internships, part-time work, and unknown types.
    """
    emp_type = getattr(job, 'employment_type', None) or getattr(job, 'w2_c2c_type', None)
    
    # Check job_type list as fallback if string attributes are missing
    if not emp_type and getattr(job, 'job_type', None):
        types_str = [jt.value[0] if hasattr(jt, 'value') else str(jt) for jt in job.job_type if jt]
        if types_str:
            emp_type = ", ".join(types_str)
            
    if not emp_type:
        return False, "missing_employment_type"
        
    emp_str = str(emp_type).strip()
    if not emp_str or emp_str.lower() in ['none', 'null', 'not specified', 'unknown', 'na', 'n/a', '']:
        return False, "missing_employment_type"
        
    emp_lower = emp_str.lower()
    description = str(getattr(job, 'description', '') or '')
    explicit_w2 = bool(re.search(r'\bw-?2\b', emp_lower + ' ' + description, re.I))
    fixed_term = bool(re.search(
        r'\b(?:job|position|assignment|contract)?\s*duration\s*:\s*'
        r'(?:\d{1,2}[/-]\d{1,2}(?:[/-]\d{2,4})?\s*[-–]\s*\d{1,2}[/-]\d{1,2}[/-]\d{2,4}'
        r'|\d+\s*(?:months?|weeks?)\b)',
        description, re.I,
    ))
    contract_role = bool(re.search(
        r'\b(?:contract|contractual|temporary|fixed[ -]term)\s+(?:job|position|role|assignment)\b'
        r'|\b(?:job|position|role|assignment)\s+(?:is\s+)?(?:contract|contractual|temporary|fixed[ -]term)\b',
        description, re.I,
    ))
    if (fixed_term or contract_role) and not explicit_w2:
        return False, "contract_or_other_type"
    
    # W2 contracts qualify; other contracts do not.
    if re.search(r'\b(contract\s+w-?2|w-?2)\b', emp_lower):
        return True, "w2_contract"

    if re.search(r'\b(contract|contractor|c2c|c-2-c|1099|intern|internship|co-?op|part[\s-]*time|corp\s*to\s*corp)\b', emp_lower):
        return False, "contract_or_other_type"

    if re.search(r'\bfull[\s\-_]*time\b', emp_lower):
        return True, "full_time"
        
    # Unknown or unsupported employment types are ineligible.
    return False, "ambiguous_employment_type"


def calculate_max_experience(client_exp_val: float, client_exp_raw: str = "") -> float:
    """
    Calculates the maximum allowed job experience.
    Rule:
    - If client experience is a whole number (e.g., 5, '5', '5.0'): max is 5 ('if it is 5 just get 5 year').
    - If client experience is fractional (e.g., 5.5) or plus ('5+'): max is 6 ('if it is 5.5 or 5+ get 6 years only not more than 1 year+').
    - Strictly never more than 1 year over client experience.
    """
    raw = str(client_exp_raw or "").strip()
    has_plus = '+' in raw
    
    val = float(client_exp_val) if client_exp_val else 0.0
    if raw:
        m = re.search(r'(\d+(?:\.\d+)?)', raw)
        if m:
            try:
                val = float(m.group(1))
            except ValueError:
                pass
                
    if val <= 0:
        return 1.0
        
    is_fractional = (val % 1.0 != 0)
    
    if has_plus or is_fractional:
        max_exp = float(math.ceil(val) if is_fractional else int(val) + 1)
        if max_exp > val + 1.0:
            max_exp = val + 1.0
        return max_exp
    else:
        return float(val)


def extract_job_experience(job) -> Optional[float]:
    """Extracts required experience years from job.experience or job.description."""
    job_exp_str = getattr(job, 'experience', '') or ''
    if job_exp_str:
        # e.g., '5+ years', '5-7 years', '6 years'
        m = re.search(r'(\d+(?:\.\d+)?)', str(job_exp_str))
        if m:
            return float(m.group(1))
            
    # Fallback to job.description
    desc = getattr(job, 'description', '') or ''
    if desc:
        try:
            from jobspy_enhanced.dice.util import extract_experience_from_description
            extracted = extract_experience_from_description(desc)
            if extracted:
                m = re.search(r'(\d+(?:\.\d+)?)', str(extracted))
                if m:
                    return float(m.group(1))
        except Exception:
            pass
            
    return None


def experience_matches(job, client_years):
    stated = getattr(job, 'experience', None)
    if not stated:
        description = getattr(job, 'description', None) or ''
        if description:
            from jobspy_enhanced.dice.util import extract_experience_from_description
            stated = extract_experience_from_description(description)
    if not stated:
        return False
    numbers = re.findall(r'\d+(?:\.\d+)?', str(stated))
    if not numbers:
        return False
    lower = float(numbers[0])
    upper = float(numbers[1]) if len(numbers) > 1 and re.search(r'\d\s*[-–]\s*\d', str(stated)) else None
    years = float(client_years)
    if upper is not None:
        return lower - 1 <= years <= upper + 1
    if '+' in str(stated):
        return years >= lower - 1
    return abs(years - lower) <= 1


def is_recent_posting(job, now=None):
    value = getattr(job, 'posted_at', None)
    if not value:
        return False
    try:
        posted = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except ValueError:
        return False
    if posted.tzinfo is None:
        return False
    now = now or datetime.now(timezone.utc)
    age = now - posted.astimezone(timezone.utc)
    return timedelta(0) <= age <= timedelta(hours=72)


def matches_location_preference(job, location_preferences: List[str], work_preference: str = "all", client_country: str = "United States") -> bool:
    """
    Checks if job matches the client's location preferences.
    Handles state names, 2-letter state abbreviations, cities, countries, and remote options.
    """
    if not location_preferences:
        return True
        
    norm_client_country = str(client_country or "United States").strip().lower()

    # Check if nationwide or unconstrained
    for p in location_preferences:
        if not p: continue
        p_clean = str(p).strip().lower()
        if p_clean in ["all", "na", "no", "none", "n/a"]:
            return True
        if p_clean in ["united states", "usa", "us"]:
            if norm_client_country in ["united states", "usa", "us"]:
                return True
        for c_main, aliases in [
            ("united kingdom", ["united kingdom", "uk", "great britain", "gb", "england", "scotland", "wales"]),
            ("canada", ["canada", "ca"]),
            ("ireland", ["ireland", "ie"]),
            ("germany", ["germany", "de"]),
            ("australia", ["australia", "au"]),
            ("india", ["india", "in"])
        ]:
            if p_clean in aliases:
                job_cntry = str(getattr(getattr(job, 'location', None), 'country', '') or '').strip().lower()
                job_disp = (job.location.display_location() if hasattr(job, 'location') and job.location and hasattr(job.location, 'display_location') else str(getattr(job, 'location', '') or '')).lower()
                if job_cntry in aliases or any(re.search(r'\b' + re.escape(a) + r'\b', job_disp) for a in aliases):
                    return True
                if norm_client_country in aliases and (getattr(job, 'is_remote', False) or not getattr(job, 'location', None)):
                    return True
            
    # Extract preferred state codes, names, and cities
    pref_state_codes: Set[str] = set()
    pref_state_names: Set[str] = set()
    pref_cities: Set[str] = set()
    allow_remote = False
    
    for p in location_preferences:
        if not p: continue
        p_str = str(p).strip().lower()
        if p_str == 'remote':
            allow_remote = True
            continue
            
        # Check if single state code (e.g. 'ct')
        if p_str in US_STATES:
            pref_state_codes.add(p_str)
            pref_state_names.add(US_STATES[p_str])
            continue
            
        # Check if single state name (e.g. 'connecticut')
        if p_str in US_STATE_NAMES:
            pref_state_names.add(p_str)
            pref_state_codes.add(US_STATE_NAMES[p_str])
            continue
            
        # Check comma separated city/state (e.g. 'Dallas, TX' or 'Hartford, CT')
        if ',' in p_str:
            parts = [x.strip() for x in p_str.split(',')]
            if len(parts) >= 2:
                pref_cities.add(parts[0])
                st_part = parts[1]
                if st_part in US_STATES:
                    pref_state_codes.add(st_part)
                    pref_state_names.add(US_STATES[st_part])
                elif st_part in US_STATE_NAMES:
                    pref_state_names.add(st_part)
                    pref_state_codes.add(US_STATE_NAMES[st_part])
                continue
                
        # Otherwise treat as city
        pref_cities.add(p_str)

    is_remote = getattr(job, 'is_remote', False)
    
    # If job is 100% remote
    if is_remote:
        # If client's work preference is remote, or client explicitly added 'remote' to location preferences
        if work_preference == 'remote' or allow_remote:
            return True
        # If client allows 'all' (hybrid/onsite/remote) and job has no conflicting physical state requirement
        if work_preference == 'all' and not getattr(job, 'location', None):
            return True
            
    loc = getattr(job, 'location', None)
    if not loc:
        # If no location given, only match if remote is allowed
        return is_remote and (work_preference in ['all', 'remote'] or allow_remote)
        
    city = (getattr(loc, 'city', '') or '').strip().lower()
    state = (getattr(loc, 'state', '') or '').strip().lower()
    display_loc = (loc.display_location() if hasattr(loc, 'display_location') else str(loc)).lower()
    
    # Normalize job state to code and name
    job_state_code = ''
    job_state_name = ''
    if state in US_STATES:
        job_state_code = state
        job_state_name = US_STATES[state]
    elif state in US_STATE_NAMES:
        job_state_name = state
        job_state_code = US_STATE_NAMES[state]
    else:
        # Try finding state in display_loc
        for st_c, st_n in US_STATES.items():
            if re.search(r'\b' + re.escape(st_c) + r'\b', display_loc) or re.search(r'\b' + re.escape(st_n) + r'\b', display_loc):
                job_state_code = st_c
                job_state_name = st_n
                break
                
    # If job has a physical state and it contradicts the client's preferences: reject!
    if job_state_code and pref_state_codes and job_state_code not in pref_state_codes:
        return False
        
    # Check for positive state match
    if job_state_code and job_state_code in pref_state_codes:
        return True
    if job_state_name and job_state_name in pref_state_names:
        return True
        
    # Check for city match
    if city and city in pref_cities:
        return True
        
    # Check display_loc match against preferred strings
    for p in location_preferences:
        p_clean = str(p).strip().lower()
        if p_clean in display_loc:
            return True

    return False


def matches_preferences(job, prefs):
    if not prefs or str(prefs).strip().lower() == 'na':
        return True
    prefs_lower = str(prefs).lower()
    title_lower = (job.title or "").lower()
    if "avoid" in prefs_lower or "do not apply" in prefs_lower or "don't apply" in prefs_lower:
        for term in ("architect", "senior", "lead", "manager"):
            if term in prefs_lower and term in title_lower:
                return False
    if "apply only to" in prefs_lower:
        match = re.search(r'apply only to([^:]+)', prefs_lower)
        if match:
            only_roles = [r.strip() for r in match.group(1).split(',')]
            if only_roles and not any(r in title_lower for r in only_roles if r):
                return False
    return True


def filter_jobs_for_client(jobs, requirements, decision_reasons=None):
    """
    Applies business rules to filter scraped jobs based on API requirements:
    1. Company exclusion
    2. Domain / Job Roles match (rejects domain mismatches)
    3. Experience check against the posting's stated requirement
    4. Location preference check (state/city matching, remote handling)
    5. Work preference check (remote / hybrid / all)
    6. Sponsorship check
    7. Custom client preferences (avoid architect, lead, etc.)
    """
    filtered_jobs = []
    seen_urls = set()
    
    client_exp_val = requirements.get("experience", 0.0)
    normalize_company = lambda value: re.sub(r'[^a-z0-9]+', ' ', str(value or '').lower()).strip()
    exclude_list = [normalize_company(c) for c in requirements.get("exclude_companies", []) if normalize_company(c) not in ('', 'na')]
    work_pref = requirements.get("work_preference", "all").lower()
    sponsorship = requirements.get("sponsorship", "no").lower()
    locations = requirements.get("locations", [])
    
    # Resolve domain allowed roles
    primary_role = requirements.get("role", "")
    alternate_roles = requirements.get("alternate_roles", "")
    role_data = requirements.get("role_data", None)
    country = requirements.get("country", "United States")
    allowed_roles = resolve_allowed_roles(primary_role, alternate_roles, role_data, country=country)
    
    client_prefs = requirements.get("client_preferences", "")
    rejection_reasons = {"easy_apply": 0, "posted_at": 0, "company": 0, "role": 0, "employment_type": 0, "experience": 0, "location": 0, "work_pref": 0, "sponsorship": 0, "client_prefs": 0}
    
    for job in jobs:
        if not job or not getattr(job, 'job_url', None):
            continue
            
        if job.job_url in seen_urls:
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "duplicate_url"
            continue

        if getattr(job, 'is_easy_apply', None) is not True:
            rejection_reasons["easy_apply"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "easy_apply"
            continue

        if not is_recent_posting(job):
            rejection_reasons["posted_at"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "posted_at"
            continue
            
        # 1. Company exclusion
        comp_name = normalize_company(getattr(job, 'company_name', ''))
        if exclude_list and (not comp_name or comp_name in exclude_list):
            rejection_reasons["company"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "company"
            continue
            
        # 2. Domain / Job Role check (only get jobs in the domain job roles)
        job_title = getattr(job, 'title', '') or ''
        if not matches_job_role(job_title, allowed_roles):
            rejection_reasons["role"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "role"
            continue
            
        # 2b. Employment type check (Full Time vs Contract/W2/C2C vs Internship)
        client_exp_float = float(client_exp_val) if client_exp_val else 0.0
        is_emp_ok, emp_reason = matches_employment_type(job, client_exp_float)
        if not is_emp_ok:
            rejection_reasons["employment_type"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "employment_type"
            continue

        # 3. Experience check
        if not experience_matches(job, client_exp_val):
            rejection_reasons["experience"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "experience"
            continue
            
        # 4. Location preference check
        if not matches_location_preference(job, locations, work_pref, client_country=country):
            rejection_reasons["location"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "location"
            continue
            
        # 5. Work preference check
        is_remote = getattr(job, 'is_remote', False)
        desc_lower = (getattr(job, 'description', '') or "").lower()
        title_lower = job_title.lower()
        
        if work_pref == 'remote':
            if not is_remote:
                rejection_reasons["work_pref"] += 1
                if decision_reasons is not None:
                    decision_reasons[job.job_url] = "work_pref"
                continue
        elif work_pref == 'hybrid':
            is_hybrid = False
            if "hybrid" in desc_lower or "hybrid" in title_lower:
                is_hybrid = True
            if not is_hybrid:
                rejection_reasons["work_pref"] += 1
                if decision_reasons is not None:
                    decision_reasons[job.job_url] = "work_pref"
                continue
                
        # 6. Sponsorship check
        if sponsorship == 'yes':
            positive = getattr(job, 'willing_to_sponsor', None) is True or bool(re.search(r'\b(willing to sponsor|visa sponsorship available|sponsorship provided)\b', desc_lower))
            negative = bool(re.search(r'\b(no sponsorship|no h1b|no visa sponsorship|unable to sponsor)\b', desc_lower))
            if not positive or negative:
                rejection_reasons["sponsorship"] += 1
                if decision_reasons is not None:
                    decision_reasons[job.job_url] = "sponsorship"
                continue
                
        # 7. Client Preferences (custom rule matching)
        if not matches_preferences(job, client_prefs):
            rejection_reasons["client_prefs"] += 1
            if decision_reasons is not None:
                decision_reasons[job.job_url] = "client_prefs"
            continue
            
        seen_urls.add(job.job_url)
        filtered_jobs.append(job)
        if decision_reasons is not None:
            decision_reasons[job.job_url] = "accepted"
        
    print(f"Filter stats: {len(jobs)} input -> {len(filtered_jobs)} matched. Rejections: {rejection_reasons}")
    return filtered_jobs

