import os
from pathlib import Path
from urllib.parse import quote_plus
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()
conn_str = (
    f"postgresql+psycopg2://{quote_plus(os.getenv('AACT_USER'))}:{quote_plus(os.getenv('AACT_PASSWORD'))}"
    f"@aact-db.ctti-clinicaltrials.org:5432/aact"
)
engine = create_engine(conn_str, pool_pre_ping=True)

SQL = """
WITH target_studies AS (
    SELECT nct_id
    FROM ctgov.studies
    WHERE study_type = 'INTERVENTIONAL'
      AND phase IN ('PHASE2', 'PHASE3', 'PHASE2/PHASE3', 'PHASE1/PHASE2')
      AND start_date >= '2015-01-01'
)
SELECT
    f.nct_id,
    TRIM(f.country) AS country,
    COUNT(*) AS sites_in_country
FROM ctgov.facilities f
INNER JOIN target_studies ts ON f.nct_id = ts.nct_id
WHERE f.country IS NOT NULL AND TRIM(f.country) != ''
GROUP BY f.nct_id, TRIM(f.country);
"""

print("Pulling pre-aggregated facilities by country...")
with engine.connect() as conn:
    df = pd.read_sql(text(SQL), conn)

out_path = Path("data/raw/facilities.parquet")
df.to_parquet(out_path, index=False)
print(f"Done! Saved {len(df):,} rows to {out_path}")