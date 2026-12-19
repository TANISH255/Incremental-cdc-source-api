FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    DB_PATH=/app/data/app.db

COPY requirements-docker.txt .
RUN pip install --no-cache-dir -r requirements-docker.txt

COPY app ./app
COPY seed ./seed
COPY samples ./samples

# The SQLite file lives in /app/data. Mount a volume here to keep data across restarts.
RUN mkdir -p /app/data
VOLUME ["/app/data"]

EXPOSE 8000
# Pass API_KEY at run time with: docker run --env-file .env -p 8000:8000 ...
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
