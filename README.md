# Data Pipeline Lab: how accurate is the U.S. electricity demand forecast?

An end-to-end data engineering project that collects hourly data from the U.S. Energy Information
Administration (EIA) API, cleans and models it, runs every day with Airflow and shows the results in
Power BI. It is a learning project, not a production system.

![Power BI dashboard](docs/dashboard.png)

## Question

How close is the day-ahead demand forecast to the real demand in four grid operators?

## Findings (14–20 December 2026)

| Grid operator | Mean absolute percentage error |
|---|---|
| ERCO (Texas) | 1.0% |
| NYIS (New York) | 2.3% |
| PJM (eastern U.S.) | 3.0% |
| CISO (California) | 10.1% |

- In California the forecast ran well below demand from 17:00 to 23:00 UTC (9 a.m. to 3 p.m.
  local time).
- The largest miss was 10,632 MWh on 19 December at 22:00 UTC.
- The cause is not confirmed yet. Solar generation and batteries are the first thing to check.
- This is one week of data, so it is not a general conclusion.

## Architecture

```
EIA API -> Python (httpx) -> Raw Parquet -> Polars -> Clean Parquet -> DuckDB -> dbt -> Power BI
          |_______________________ orchestrated daily by Airflow (Docker) __________________|
```

| Step | Tool |
|---|---|
| Extract | Python, httpx (retries, API key protection) |
| Clean | Polars (rejected rows are kept with the reason) |
| Store | DuckDB |
| Model and test | dbt (staging, intermediate, marts) |
| Orchestrate | Apache Airflow 3 in Docker |
| Visualize | Power BI (project files in `dashboard_demanda.pbip`) |
| Quality | pytest, Ruff, GitHub Actions |

## Run it

You need [uv](https://docs.astral.sh/uv/) and, for Airflow, Docker.

```bash
uv sync
# Demo with synthetic data, no API key needed
uv run python -m pipeline_lab run --synthetic --output-dir data/synthetic
```

For real data, copy `.env.example` to `.env`, add your own `EIA_API_KEY` and then start Airflow:

```bash
docker compose -f airflow/docker-compose.yml up --build
```

Open http://localhost:8080 and turn on the `eia_demanda` DAG. It loads the last 7 days, builds the
dbt models and exports the file that Power BI reads.

## Next steps

- Load more weeks of data and investigate the California gap.
- Move the warehouse to BigQuery and create the resources with Terraform.
- Add monitoring and data freshness checks.

## About me

I am Catalina García, a metallurgical engineer who moved from inspection and risk work in oil and gas
to data analytics. Energy data is where both experiences meet.

More detail (in Spanish): [docs/README.es.md](docs/README.es.md)
