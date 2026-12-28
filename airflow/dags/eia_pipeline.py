"""Pipeline diario: traer y limpiar datos de EIA, modelar con dbt y exportar para Power BI."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROYECTO = "/opt/pipeline"
PYTHON = "/opt/pipeline-venv/bin/python"
DBT = "/opt/pipeline-venv/bin/dbt"
BODEGA = f"{PROYECTO}/data/warehouse/analytics.duckdb"

with DAG(
    dag_id="eia_demanda",
    schedule="0 11 * * *",  # 11:00 UTC = 6:00 a. m. en Colombia
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
) as dag:
    traer_limpiar_cargar = BashOperator(
        task_id="traer_limpiar_cargar",
        # Ultimos 7 dias completos; volver a cargar un dia no duplica filas.
        bash_command=(
            f"cd {PROYECTO} && PYTHONPATH=src {PYTHON} -m pipeline_lab run --live "
            "--start $(date -u -d '7 days ago' +%F) --end $(date -u -d '1 day ago' +%F)"
        ),
    )

    modelar_con_dbt = BashOperator(
        task_id="modelar_con_dbt",
        bash_command=(
            f"cd {PROYECTO}/dbt && DBT_DUCKDB_PATH={BODEGA} "
            f"DBT_TARGET_PATH=/tmp/dbt-target DBT_LOG_PATH=/tmp/dbt-logs "
            f"{DBT} build --profiles-dir ."
        ),
    )

    exportar_para_power_bi = BashOperator(
        task_id="exportar_para_power_bi",
        bash_command=(
            f'cd {PROYECTO} && {PYTHON} -c "'
            "import duckdb; "
            f"duckdb.connect('{BODEGA}', read_only=True)"
            '.sql(\\"SELECT * FROM marts.mart_demand_vs_forecast '
            "WHERE date_utc >= DATE '2026-12-01'\\\")"
            ".write_parquet('data/demanda_vs_pronostico.parquet')\""
        ),
    )

    traer_limpiar_cargar >> modelar_con_dbt >> exportar_para_power_bi
