FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY punchclock ./punchclock
COPY sql ./sql
RUN useradd -r -u 10001 app && mkdir -p /app/.local && chown app /app/.local
USER app
EXPOSE 8080
CMD ["uvicorn", "punchclock.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080"]
