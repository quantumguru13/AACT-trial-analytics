# Clinical Trial Execution & Failure Analytics (AACT)

An end-to-end analytics pipeline and interactive 3-page Power BI dashboard analyzing **71,652 Phase 2/3 clinical trials (2015–2025)** from the AACT (ClinicalTrials.gov) database to uncover the primary operational drivers of early trial termination.

## Dashboard Preview

### 1. Executive Overview
![Executive Overview](asswets/Screenshot%202026-12-25%20233450.png)

### 2. Country & Site Selection Benchmarking
![Country & Site Benchmarking](asswets/Screenshot%202026-12-25%20233514.png)

### 3. Root-Cause Deep Dive
![Root-Cause Deep Dive](asswets/Screenshot%202026-12-25%20233413.png)

---

## Key Findings
* **Operational failures outweigh scientific failures 2-to-1:** Across **9,560 early-stopped trials** (impacting **780,626 actual patients**), pure **Accrual / Enrollment (21.3%)** and **Funding / Business (21.1%)** failures are each more than double pure **Safety / Efficacy (9.9%)** failures.
* **Multi-label root causes matter:** **9.0% (862 trials)** failed due to overlapping causes—led by *Accrual + COVID (222)*, *Safety/Efficacy + Funding (184)*, and *Accrual + Funding (183)*.
* **Site footprint drives completion:** Medium (**11–50 sites, 78.67%**) and Large (**51+ sites, 79.11%**) multi-site trials achieve significantly higher completion rates than single-site trials (**74.64%**) or trials withdrawn before site activation (**35.76%**).

## Tech Stack
* **Data Engineering:** Python, DuckDB, Parquet
* **Data Modeling:** 4-table Star Schema (`fact_trials`, `bridge_stop_reasons`, `dim_trial_countries`, `mart_country_scorecard`)
* **BI & Visualization:** Power BI Desktop, DAX
