from pathlib import Path
import duckdb

RAW_DIR = Path("data/raw")
OUT_DIR = Path("data/processed")
OUT_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = Path("data/aact_analytics.duckdb")


def main():
    required = ["studies", "sponsors", "conditions", "interventions", "facilities"]
    for tbl in required:
        if not (RAW_DIR / f"{tbl}.parquet").exists():
            raise FileNotFoundError(
                f"Missing {RAW_DIR / f'{tbl}.parquet'}. Wait for 01_extract_aact.py to finish."
            )

    con = duckdb.connect(str(DB_PATH))

    print("1. Loading raw Parquet tables into DuckDB views...")
    for tbl in required:
        path = (RAW_DIR / f"{tbl}.parquet").as_posix()
        con.execute(f"CREATE OR REPLACE VIEW raw_{tbl} AS SELECT * FROM read_parquet('{path}');")

    print("2. Building fact_trials (1 row per nct_id) with all 5 fixes applied...")
    con.execute(r"""
    CREATE OR REPLACE TABLE fact_trials AS
    WITH lead_sponsor AS (
        SELECT
            nct_id,
            ANY_VALUE(agency_class) AS sponsor_type,
            ANY_VALUE(sponsor_name) AS sponsor_name
        FROM raw_sponsors
        GROUP BY nct_id
    ),
    primary_condition AS (
        SELECT
            nct_id,
            STRING_AGG(condition, ' | ') AS all_conditions,
            CASE
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(cancer|carcinoma|tumor|tumour|leukemia|lymphoma|melanoma|myeloma|sarcoma|glioma|oncology|neoplasm)\b')
                    THEN 'Oncology'
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(heart|cardiac|cardiovascular|coronary|hypertension|atrial|vascular|stroke|myocardial|arrhythmia)\b')
                    THEN 'Cardiology'
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(alzheimer|parkinson|epilepsy|migraine|sclerosis|neurologic|neurological|dementia|brain|spinal|seizure)\b')
                    THEN 'Neurology'
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(covid|hiv|hepatitis|influenza|infection|bacterial|viral|malaria|tuberculosis|sepsis|pneumonia)\b')
                    THEN 'Infectious Disease'
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(diabetes|obesity|metabolic|thyroid|lipid|cholesterol|endocrine|nash|nafld)\b')
                    THEN 'Endocrinology / Metabolic'
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(arthritis|lupus|psoriasis|crohn|colitis|autoimmune|asthma|eczema|dermatitis|inflammatory)\b')
                    THEN 'Immunology / Inflammation'
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(depression|schizophrenia|bipolar|anxiety|ptsd|adhd|autism|psychiatric|substance|alcohol)\b')
                    THEN 'Psychiatry'
                WHEN REGEXP_MATCHES(LOWER(STRING_AGG(condition, ' ')), '\b(copd|pulmonary|respiratory|lung|fibrosis|bronchitis|sleep apnea)\b')
                    THEN 'Respiratory'
                ELSE 'Other'
            END AS therapeutic_area
        FROM raw_conditions
        GROUP BY nct_id
    ),
    primary_intervention AS (
        SELECT
            nct_id,
            ANY_VALUE(intervention_type) AS primary_intervention_type
        FROM raw_interventions
        GROUP BY nct_id
    ),
    facility_agg AS (
        SELECT
            nct_id,
            COUNT(*) AS site_count_raw,
            COUNT(DISTINCT country) AS country_count
        FROM raw_facilities
        WHERE country IS NOT NULL
        GROUP BY nct_id
    ),
    base AS (
        SELECT
            s.nct_id,
            s.brief_title,
            UPPER(TRIM(s.overall_status)) AS overall_status,
            s.phase,
            s.enrollment,
            UPPER(TRIM(COALESCE(s.enrollment_type, 'UNKNOWN'))) AS enrollment_type,
            CAST(s.start_date AS DATE) AS start_date,
            EXTRACT(YEAR FROM CAST(s.start_date AS DATE)) AS start_year,
            -- Fix #4: Mature cohort flag to prevent survivorship bias in recent years
            CASE
                WHEN EXTRACT(YEAR FROM CAST(s.start_date AS DATE)) <= 2022 THEN 1
                ELSE 0
            END AS is_mature_cohort,
            CAST(s.completion_date AS DATE) AS completion_date,
            -- Fix #3: NULLIF(..., 0) so 0 values fall back properly
            COALESCE(
                NULLIF(s.actual_duration, 0),
                CASE
                    WHEN s.completion_date IS NOT NULL AND s.start_date IS NOT NULL
                         AND CAST(s.completion_date AS DATE) > CAST(s.start_date AS DATE)
                    THEN ROUND((CAST(s.completion_date AS DATE) - CAST(s.start_date AS DATE)) / 30.44, 1)
                    ELSE NULL
                END
            ) AS duration_months,
            COALESCE(NULLIF(s.number_of_facilities, 0), f.site_count_raw, 0) AS site_count,
            COALESCE(f.country_count, 0) AS country_count,
            s.number_of_arms,
            s.why_stopped,
            -- Fix #2: Compound negation guard (handles "no safety or efficacy concerns", etc.)
            REGEXP_REPLACE(
                LOWER(COALESCE(s.why_stopped, '')),
                '\b(no|not|non|without|unrelated to|not due to|not related to|no new)\s+(safety|efficacy|toxicity|adverse|side effect)(s)?(\s+(or|and)\s+(safety|efficacy|toxicity|adverse|side effect)(s)?)?(\s+(concerns|issues|reasons|signals))?\b',
                '',
                'g'
            ) AS why_stopped_no_neg_safety,
            LOWER(COALESCE(s.why_stopped, '')) AS why_stopped_lower,
            COALESCE(sp.sponsor_type, 'OTHER') AS sponsor_type,
            COALESCE(sp.sponsor_name, 'Unknown') AS sponsor_name,
            COALESCE(c.therapeutic_area, 'Other') AS therapeutic_area,
            COALESCE(i.primary_intervention_type, 'OTHER') AS intervention_type
        FROM raw_studies s
        LEFT JOIN lead_sponsor sp ON s.nct_id = sp.nct_id
        LEFT JOIN primary_condition c ON s.nct_id = c.nct_id
        LEFT JOIN primary_intervention i ON s.nct_id = i.nct_id
        LEFT JOIN facility_agg f ON s.nct_id = f.nct_id
    ),
    flagged AS (
        SELECT
            *,
            CASE
                WHEN overall_status = 'COMPLETED' THEN 'Completed'
                WHEN overall_status IN ('TERMINATED', 'WITHDRAWN', 'SUSPENDED') THEN 'Stopped Early'
                WHEN overall_status IN ('RECRUITING', 'ACTIVE_NOT_RECRUITING', 'ENROLLING_BY_INVITATION', 'NOT_YET_RECRUITING') THEN 'Active / Ongoing'
                ELSE 'Unknown / Other'
            END AS outcome_group,

            -- Fix -- Fix #1: Raw string ensures \b word boundaries work properly
            CASE
                WHEN overall_status IN ('TERMINATED', 'WITHDRAWN', 'SUSPENDED')
                     AND REGEXP_MATCHES(
                         why_stopped_lower,
                         '\b(recruit|recruiting|recruitment|enroll|enrolled|enrolling|enrollment|accrual|accrue|low rate|slow rate|sample size|insufficient subjects|lack of eligible|no eligible|few patients|low patient|slow patient)\b'
                     )
                THEN 1 ELSE 0
            END AS is_accrual,

            CASE
                WHEN overall_status IN ('TERMINATED', 'WITHDRAWN', 'SUSPENDED')
                     AND REGEXP_MATCHES(
                         why_stopped_no_neg_safety,
                         '\b(efficacy|futility|futile|safety|toxicity|toxic|adverse|interim analysis|dsmb|side effects|mortality|lack of benefit|lack of effect|did not meet)\b'
                     )
                THEN 1 ELSE 0
            END AS is_safety_efficacy,

            CASE
                WHEN overall_status IN ('TERMINATED', 'WITHDRAWN', 'SUSPENDED')
                     AND REGEXP_MATCHES(
                         why_stopped_lower,
                         '\b(fund|funded|funding|budget|business|strategic|strategy|commercial|pipeline|portfolio|financial|cost|costs|resource|resources|supply|acquired|acquisition|grant|sponsor decision|company decision)\b'
                     )
                THEN 1 ELSE 0
            END AS is_funding_business,

            CASE
                WHEN overall_status IN ('TERMINATED', 'WITHDRAWN', 'SUSPENDED')
                     AND REGEXP_MATCHES(
                         why_stopped_lower,
                         '\b(covid|covid-19|pandemic|sars-cov-2|regulatory|fda|irb|investigator left|pi left|ethics committee)\b'
                     )
                THEN 1 ELSE 0
            END AS is_covid_external
        FROM base
    )
    SELECT
        nct_id,
        brief_title,
        overall_status,
        outcome_group,
        phase,
        enrollment,
        enrollment_type,
        start_date,
        start_year,
        is_mature_cohort,
        completion_date,
        duration_months,
        site_count,
        country_count,
        number_of_arms,
        why_stopped,
        sponsor_type,
        sponsor_name,
        therapeutic_area,
        intervention_type,
        is_accrual,
        is_safety_efficacy,
        is_funding_business,
        is_covid_external,
        (is_accrual + is_safety_efficacy + is_funding_business + is_covid_external) AS stop_reason_count,

        -- Exact full-sentence combination label (for deep-dive tables & tooltips)
        CASE
            WHEN outcome_group != 'Stopped Early' THEN 'Not Stopped'
            WHEN (is_accrual + is_safety_efficacy + is_funding_business + is_covid_external) = 0 THEN 'Other / Unspecified'
            ELSE CONCAT_WS(' + ',
                CASE WHEN is_accrual = 1 THEN 'Accrual / Enrollment' END,
                CASE WHEN is_safety_efficacy = 1 THEN 'Safety / Efficacy' END,
                CASE WHEN is_funding_business = 1 THEN 'Funding / Business' END,
                CASE WHEN is_covid_external = 1 THEN 'COVID / External' END
            )
        END AS stop_reason_combo,

        -- Clean 6-slice label for executive pie/bar charts
        CASE
            WHEN outcome_group != 'Stopped Early' THEN 'Not Stopped'
            WHEN (is_accrual + is_safety_efficacy + is_funding_business + is_covid_external) = 0 THEN 'Other / Unspecified'
            WHEN (is_accrual + is_safety_efficacy + is_funding_business + is_covid_external) > 1 THEN 'Multiple Reasons'
            WHEN is_accrual = 1 THEN 'Accrual / Enrollment'
            WHEN is_safety_efficacy = 1 THEN 'Safety / Efficacy'
            WHEN is_funding_business = 1 THEN 'Funding / Business'
            WHEN is_covid_external = 1 THEN 'COVID / External'
        END AS stop_reason_chart_label,

        -- Site Footprint Tier
        CASE
            WHEN site_count = 0 THEN 'No Site Listed'
            WHEN site_count = 1 THEN '1. Single Site (1)'
            WHEN site_count BETWEEN 2 AND 10 THEN '2. Small (2-10)'
            WHEN site_count BETWEEN 11 AND 50 THEN '3. Medium (11-50)'
            ELSE '4. Large (51+)'
        END AS site_tier,

        -- Enrollment Velocity KPIs (strictly ACTUAL enrollment & valid duration)
        CASE
            WHEN enrollment_type = 'ACTUAL' AND enrollment > 0 AND duration_months > 0
            THEN ROUND(enrollment / duration_months, 2)
            ELSE NULL
        END AS patients_per_month,

        CASE
            WHEN enrollment_type = 'ACTUAL' AND enrollment > 0 AND duration_months > 0 AND site_count > 0
            THEN ROUND((enrollment / duration_months) / site_count, 3)
            ELSE NULL
        END AS patients_per_site_per_month
    FROM flagged;
    """)

    print("3. Building bridge_stop_reasons (key + label only, safe for Power BI)...")
    con.execute("""
    CREATE OR REPLACE TABLE bridge_stop_reasons AS
    SELECT nct_id, 'Accrual / Enrollment' AS stop_reason FROM fact_trials WHERE is_accrual = 1
    UNION ALL
    SELECT nct_id, 'Safety / Efficacy' AS stop_reason FROM fact_trials WHERE is_safety_efficacy = 1
    UNION ALL
    SELECT nct_id, 'Funding / Business' AS stop_reason FROM fact_trials WHERE is_funding_business = 1
    UNION ALL
    SELECT nct_id, 'COVID / External' AS stop_reason FROM fact_trials WHERE is_covid_external = 1
    UNION ALL
    SELECT nct_id, 'Other / Unspecified' AS stop_reason FROM fact_trials
    WHERE outcome_group = 'Stopped Early' AND stop_reason_count = 0;
    """)

    print("4. Building dim_trial_countries (1 row per nct_id + country)...")
    con.execute("""
    CREATE OR REPLACE TABLE dim_trial_countries AS
    SELECT
        f.nct_id,
        TRIM(f.country) AS country,
        COUNT(*) AS sites_in_country
    FROM raw_facilities f
    WHERE f.country IS NOT NULL AND TRIM(f.country) != ''
    GROUP BY f.nct_id, TRIM(f.country);
    """)

    print("5. Building mart_country_scorecard (mature cohort <=2022, unbiased completion rates)...")
    con.execute("""
    CREATE OR REPLACE TABLE mart_country_scorecard AS
    SELECT
        tc.country,
        ft.therapeutic_area,
        COUNT(DISTINCT ft.nct_id) AS total_resolved_trials,
        SUM(CASE WHEN ft.outcome_group = 'Completed' THEN 1 ELSE 0 END) AS completed_trials,
        SUM(CASE WHEN ft.outcome_group = 'Stopped Early' THEN 1 ELSE 0 END) AS stopped_trials,
        SUM(ft.is_accrual) AS accrual_failed_trials,
        ROUND(100.0 * SUM(CASE WHEN ft.outcome_group = 'Completed' THEN 1 ELSE 0 END) / COUNT(DISTINCT ft.nct_id), 2) AS completion_rate_pct,
        ROUND(100.0 * SUM(ft.is_accrual) / COUNT(DISTINCT ft.nct_id), 2) AS accrual_failure_rate_pct,
        -- Fix #5: Explicitly named as trial-level velocity for trials including this country
        ROUND(MEDIAN(ft.patients_per_site_per_month), 3) AS median_trial_pts_per_site_month,
        ROUND(MEDIAN(ft.duration_months), 1) AS median_trial_duration_months
    FROM dim_trial_countries tc
    INNER JOIN fact_trials ft ON tc.nct_id = ft.nct_id
    WHERE ft.outcome_group IN ('Completed', 'Stopped Early')
      AND ft.is_mature_cohort = 1
    GROUP BY tc.country, ft.therapeutic_area
    HAVING COUNT(DISTINCT ft.nct_id) >= 15;
    """)

    for tbl in ["fact_trials", "bridge_stop_reasons", "dim_trial_countries", "mart_country_scorecard"]:
        df = con.execute(f"SELECT * FROM {tbl}").df()
        df.to_parquet(OUT_DIR / f"{tbl}.parquet", index=False)
        df.to_csv(OUT_DIR / f"{tbl}.csv", index=False)
        print(f"  -> Exported {tbl}: {len(df):,} rows")

    print("\n--- AUDIT 1: CLEAN CHART LABELS (100% MUTUALLY EXCLUSIVE) ---")
    print(con.execute("""
        SELECT
            stop_reason_chart_label,
            COUNT(*) AS trials,
            ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
        FROM fact_trials
        WHERE outcome_group = 'Stopped Early'
        GROUP BY stop_reason_chart_label
        ORDER BY trials DESC;
    """).df().to_string(index=False))

    print("\n--- AUDIT 2: TOP EXACT COMBINATIONS ---")
    print(con.execute("""
        SELECT
            stop_reason_combo,
            COUNT(*) AS trials,
            ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
        FROM fact_trials
        WHERE outcome_group = 'Stopped Early'
        GROUP BY stop_reason_combo
        ORDER BY trials DESC
        LIMIT 10;
    """).df().to_string(index=False))

    con.close()
    print("\nStep 2 complete! All 4 Star Schema tables are ready in data/processed/.")


if __name__ == "__main__":
    main()