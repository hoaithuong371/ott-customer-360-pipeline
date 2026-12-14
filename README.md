# OTT Customer 360: Search & Viewing Behavior Pipeline

End-to-end data pipeline that builds a Customer 360 view from FPT OTT
viewing logs and search logs, using a Medallion architecture
(bronze → silver → gold) and a Grafana dashboard.

## 1. Problem
- What content do users watch, and what do they search for?
- Can search behavior be mapped to content genres to profile users?

## 2. Data
| Source | Format | Size | Period |
|---|---|---|---|
| log_content | JSON (30 files) | 7.91 GB | 2022-04 |
| log_search | Parquet | 2,366,972 rows | 2022-06, 2022-07 |

> **Note:** The two sources share no common users, so they are not joined
> at user level. Instead, both fact tables share conformed dimensions
> (`dim_date`, `dim_genre_group`), so search and viewing behavior are
> compared by genre and time.

## 3. Architecture
```mermaid
flowchart LR
    A[log_content JSON] -->|PySpark| B[Bronze]
    C[log_search Parquet] -->|DuckDB| B
    B --> D[Silver: cleaned]
    D --> E[Gold: fact & dim tables]
    E --> F[Grafana dashboard]
```
Gold layer: `fact_content_daily`, `fact_search_daily`, shared `dim_date`, `dim_genre_group`.

## 4. Tech stack
Python 3.11 · DuckDB · PySpark · Grafana · Vercel

## 5. Project structure
```
data/        raw / bronze / silver / gold (git-ignored)
docs/        design notes & diagrams
notebooks/   exploration (EDA)
src/         pipeline code
```

## 6. How to run
```bash
git clone https://github.com/hoaithuong371/ott-customer-360-pipeline.git
cd ott-customer-360-pipeline
cp .env.example .env   # then fill in values
# TBD: install dependencies, run pipeline
```

## 7. Status
- [x] Repo setup
- [ ] Search profiling
- [ ] Content ETL
- [ ] Data model (gold)
- [ ] Dashboard