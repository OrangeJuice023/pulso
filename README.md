# PULSO — The Open Philippine Health Data Observatory

Philippine public health data is fragmented across DOH PDFs and scattered portals. PULSO liberates it into a single, living, forecasted picture — on a fully automated, zero-cost, production-grade stack.

## Architecture

```
DOH FHSIS PDFs ──► pdfplumber extractors ──► Parquet (raw zone + quarantine)
                                                  │
                     Apache Airflow (self-hosted, │ Oracle Always Free ARM VM)
                                                  ▼
                                     DuckDB  ◄── idempotent loads
                                                  │
                                     dbt-duckdb (staging ► marts, tested)
                                                  │
                    ┌─────────────────────────────┼──────────────────────┐
                    ▼                             ▼                      ▼
        AI quality copilot              SARIMAX forecasts          Dashboards
     (profiles every run, files      (per region, tracked        (Looker Studio +
      GitHub Issues with LLM          in MLflow)                  public site)
      diagnoses via Groq)
```

## Why these choices

- **Airflow over GitHub Actions cron** — DOH drops PDFs irregularly; backfills, retries, and SLA monitoring are the actual requirement, not a nice-to-have.
- **DuckDB over BigQuery/Snowflake** — the full dataset is single-digit GB. In-process analytics with a native dbt adapter, no 60-day sandbox expiry, no credit card, no bill.
- **Quarantine, never drop** — rows that fail validation are preserved with a reason. The copilot reads them; nothing fails silently.
- **The copilot explains, it never decides** — all checks are deterministic SQL; the LLM writes the diagnosis a human reads in the GitHub Issue.

## Run it

```bash
cd infra && docker compose up -d      # Airflow UI :8080, MLflow :5000
```

Drop FHSIS PDFs in `data/pdfs/`, unpause `pulso_weekly`, and backfill:

```bash
airflow dags backfill pulso_weekly -s 2022-01-01 -e 2026-01-01
```

## Repo map

| Path | What it proves |
|---|---|
| `dags/` | Orchestration: retries, backfills, trigger rules |
| `extractors/` | The hard part — PDF table extraction with layout-drift fingerprinting |
| `transform/` | dbt: staged, tested, documented models |
| `copilot/` | Data quality as a discipline + applied LLM engineering |
| `ml/` | MLOps: experiment tracking, holdout evaluation |
| `infra/` | Self-hosted, ARM-native, $0/month |
| `site/` | The public observatory landing — 3D scroll journey, zero build step |

## Deploy the landing (Vercel)

Import the repo on Vercel — `vercel.json` already points the output at `site/`, no build command needed. (If Vercel asks, set Framework to **Other** or set Root Directory to `site`.) What you push is what serves.

Built by [Gervi Corado](https://github.com/OrangeJuice023).
