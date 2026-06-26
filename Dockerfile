FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ ./app/
COPY worker/ ./worker/
COPY scripts/ ./scripts/

# Default command runs the API; docker-compose overrides this for worker/bootstrap.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
