import psycopg2
from psycopg2.extras import execute_values
from config import DATABASE_URL, validate_config

def get_connection():
    validate_config()
    return psycopg2.connect(DATABASE_URL)

def upsert_jobs(jobs_data):
    """
    Inserts jobs into PostgreSQL in AWS. Skips existing jobs (duplicate URL + applywizz_id).
    
    jobs_data should be a list of dicts:
    [{'url': '...', 'title': '...', 'company': '...', 'applywizz_id': '...', 'company_email': '...'}]
    
    Returns: (inserted_count, skipped_count)
    """
    if not jobs_data:
        return 0, 0

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            query = """
                INSERT INTO public.dice_scraped_jobs (url, title, company, applywizz_id, company_email, description, location, job_type, scraped_experience, search_keyword, search_location, posted_at, updated_at)
                VALUES %s
                ON CONFLICT (url, applywizz_id) DO NOTHING
                RETURNING id;
            """
            
            values = [
                (j['url'], j.get('title'), j.get('company'), j['applywizz_id'], j.get('company_email'),
                 j.get('description'), j.get('location'), j.get('job_type'),
                 j.get('scraped_experience'), j.get('search_keyword'), j.get('search_location'), j.get('posted_at'), j.get('updated_at'))
                for j in jobs_data
            ]
            
            # Using RETURNING with execute_values to get the count of inserted rows
            # is a bit tricky, but we can do it by checking the result of fetchall
            # Note: execute_values doesn't fetch, we must explicitly fetch if we use RETURNING
            # Alternatively, we can use standard parameterized execute if we need exact counts easily,
            # but execute_values is much faster for batches.
            # However, execute_values doesn't return the fetched rows by default unless we set fetch=True.
            
            inserted_rows = execute_values(cur, query, values, fetch=True)
            conn.commit()
            
            inserted = len(inserted_rows) if inserted_rows else 0
            skipped = len(jobs_data) - inserted
            return inserted, skipped
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        conn.close()
