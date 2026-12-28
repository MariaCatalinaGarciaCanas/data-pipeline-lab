# Airflow para orquestar data-pipeline-lab en tu computador.
FROM apache/airflow:3.4.1-python3.12

USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.8 /uv /bin/uv
RUN mkdir -p /opt/pipeline-venv && chown airflow /opt/pipeline-venv
USER airflow

# El proyecto usa su propio entorno, separado del de Airflow, para que no choquen versiones.
COPY pyproject.toml uv.lock /tmp/proyecto/
RUN UV_PROJECT_ENVIRONMENT=/opt/pipeline-venv UV_PYTHON="$(command -v python)" \
    UV_PYTHON_DOWNLOADS=never \
    uv sync --locked --no-dev --no-install-project --project /tmp/proyecto
