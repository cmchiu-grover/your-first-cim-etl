FROM python:3.12-slim

ENV TZ=Asia/Taipei PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY etl ./etl

# APScheduler fires the DAG daily; POST /jobs/run triggers it manually.
EXPOSE 8002
CMD ["uvicorn", "etl.service:app", "--host", "0.0.0.0", "--port", "8002"]
