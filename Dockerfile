FROM apache/airflow:2.8.1-python3.10

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    git \
    libpq-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install poetry && \
    poetry self add poetry-plugin-export

COPY pyproject.toml poetry.lock* /opt/airflow/

WORKDIR /opt/airflow
RUN poetry export -f requirements.txt --output requirements.txt --without-hashes --no-interaction \
    && pip install --no-cache-dir -r requirements.txt \
    && rm requirements.txt