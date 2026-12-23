# The web app: FastAPI, no build step. Small on purpose: no Airflow, no torch.
FROM python:3.12-slim
RUN pip install --no-cache-dir fastapi==0.168.4 uvicorn==0.58.0 argon2-cffi==25.1.0 markdown-it-py==4.4.0 \
      python-multipart==0.0.37 jinja2==3.1.6 "psycopg[binary]==3.3.5" psycopg-pool==3.3.4 requests==2.34.2 \
      pydantic==2.13.5 pydantic-settings==2.15.0
WORKDIR /opt/lakehouse
ENV PYTHONPATH=/opt/lakehouse/src:/opt/lakehouse PYTHONDONTWRITEBYTECODE=1
COPY src src
COPY agents agents
COPY web web
USER nobody
# Only caddy can reach this port, so its X-Forwarded-For is trusted. One process: it owns the report queue.
CMD ["uvicorn", "web.main:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers", "--forwarded-allow-ips", "*", "--no-access-log"]
