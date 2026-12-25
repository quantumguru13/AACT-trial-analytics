import os
from pathlib import Path
from urllib.parse import quote_plus
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

# 1. Load credentials from .env
load_dotenv()
USER = os.getenv("AACT_USER")
PASSWORD = os.getenv("AACT_PASSWORD")

if not USER or not PASSWORD:
    raise ValueError("Missing AACT_USER or AACT_PASSWORD in .env file.")

# URL-encode password in case it has special characters like @, #, !
conn_str = (
    f"postgresql+psycopg2://{quote_plus(USER)}:{quote_plus(PASSWORD)}"
    f"@aact-db.ctti-clinicaltrials.org:5432/aact"
)
engine = create_engine(conn_str, pool_pre_ping=True)

OUT_DIR = Path("data/raw")
OUT_DIR.mkdir(parents=True, exist_ok=True)

# Base filter CTE reused across all tables so every table matches our exact trial cohort
BASE_COHORT_CTE = """
WITH target_studies AS (
    SELECT nct_id
    FROM ctgov.studies
    WHERE study_type = 'INTERVENTIONAL'
      AND phase IN ('PHASE2', 'PHASE3', 'PHASE2/PHASE3', 'PHASE1/PHASE2')
      AND start_date >= '2015-01-01'
)
"""

QUERIES = {
    "studies": """
        SELECT
            s.nct_id,
            s.brief_title,
            s.overall_status,
            s.phase,
            s.enrollment,
            s.enrollment_type,
            s.start_date,
            s.primary_completion_date,
            s.completion_date,
            s.why_stopped,
            s.number_of_arms,
            c.actual_duration,
            c.number_of_facilities
        FROM ctgov.studies s
        LEFT JOIN ctgov.calculated_values c ON s.nct_id = c.nct_id
        WHERE s.study_type = 'INTERVENTIONAL'
          AND s.phase IN ('PHASE2', 'PHASE3', 'PHASE2/PHASE3', 'PHASE1/PHASE2')
          AND s.start_date >= '2015-01-01';
    """,
    "sponsors": BASE_COHORT_CTE + """
        SELECT
            sp.nct_id,
            sp.agency_class,
            sp.lead_or_collaborator,
            sp.name AS sponsor_name
        FROM ctgov.sponsors sp
        INNER JOIN target_studies ts ON sp.nct_id = ts.nct_id
        WHERE sp.lead_or_collaborator = 'lead';
    """,
    "conditions": BASE_COHORT_CTE + """
        SELECT
            co.nct_id,
            co.downcase_name AS condition
        FROM ctgov.conditions co
        INNER JOIN target_studies ts ON co.nct_id = ts.nct_id;
    """,
    "interventions": BASE_COHORT_CTE + """
        SELECT
            i.nct_id,
            i.intervention_type,
            i.name AS intervention_name
        FROM ctgov.interventions i
        INNER JOIN target_studies ts ON i.nct_id = ts.nct_id;
    """,
    "facilities": BASE_COHORT_CTE + """
        SELECT
            f.nct_id,
            f.name AS facility_name,
            f.city,
            f.state,
            f.country,
            f.status AS facility_status
        FROM ctgov.facilities f
        INNER JOIN target_studies ts ON f.nct_id = ts.nct_id;
    """,
}

def main():
    print("Testing connection to AACT PostgreSQL...")
    with engine.connect() as conn:
        version = conn.execute(text("SELECT version();")).scalar()
        print(f"Connected! Server: {version.split(',')[0]}\n")

        for name, sql in QUERIES.items():
            print(f"Pulling '{name}'...")
            df = pd.read_sql(text(sql), conn)
            out_path = OUT_DIR / f"{name}.parquet"
            df.to_parquet(out_path, index=False)
            print(f"  -> Saved {len(df):,} rows to {out_path}")

    print("\nExtraction complete. All 5 tables saved locally.")

if __name__ == "__main__":
    main()