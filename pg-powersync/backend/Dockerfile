# Build context: pg-powersync/ (so the canonical schema in db/ is copied, not duplicated).
FROM python:3.12-slim
WORKDIR /app
COPY backend/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY backend/clockapi ./clockapi
COPY db/01-schema.sql ./sql/01-schema.sql
RUN useradd -r -u 10001 app
USER app
EXPOSE 8080
CMD ["uvicorn", "clockapi.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080"]
