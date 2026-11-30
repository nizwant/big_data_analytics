# MLflow tracking server and model registry. Flags are set in docker-compose.yml.
FROM python:3.12.16-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# uid 1000 like Kafka and Hadoop, so on stage/prod the artifacts dir is chowned to 1000:1000.
RUN useradd --uid 1000 --create-home mlflow && mkdir -p /mlartifacts && chown mlflow:mlflow /mlartifacts
USER mlflow
WORKDIR /home/mlflow

EXPOSE 5000
