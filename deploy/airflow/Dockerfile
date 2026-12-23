# Airflow image with the pipeline package installed (ADR 0024).
# The official image already contains Airflow 3.4.1 installed with its
# constraints file, including the exact libraries the pipeline needs
# (pandas 3.1.2, psycopg 3.3.9, requests 2.34.2). So the pipeline is installed
# with --no-deps: pip must not upgrade or downgrade anything Airflow pinned.
# `pip check` then fails the build if the pipeline's own version ranges
# (pyproject.toml) are not satisfied by what the image has.
FROM apache/airflow:3.4.1-python3.12

WORKDIR /opt/pipeline
COPY --chown=airflow:0 pyproject.toml README.md ./
COPY --chown=airflow:0 pipeline/ pipeline/
COPY --chown=airflow:0 sql/ sql/
# Editable install: the package imports from /opt/pipeline, so pipeline/db.py
# finds the migrations in /opt/pipeline/sql next to it.
# --no-build-isolation: build with the image's own setuptools (84.x) instead
# of downloading one, so this step needs no network at all.
RUN pip install --no-cache-dir --no-deps --no-build-isolation -e . \
    && pip check \
    && python -c "import pipeline.orchestration, pipeline.maintenance"

WORKDIR /opt/airflow
