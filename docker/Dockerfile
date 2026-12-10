# Image that runs the pipeline once:  docker compose --profile run up pipeline
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app/src PIP_NO_CACHE_DIR=1
WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY src ./src
COPY dbt ./dbt
COPY sql ./sql

ENV CL_DATA_DIR=/data
VOLUME /data
CMD ["python", "-m", "cryptolake", "run", "--mode", "live"]
