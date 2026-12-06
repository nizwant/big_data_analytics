FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY health.py .

# uid 1000, like the other services; it needs no volume and no secrets.
RUN useradd --uid 1000 --no-create-home health
USER health

EXPOSE 8099
CMD ["python", "health.py"]
