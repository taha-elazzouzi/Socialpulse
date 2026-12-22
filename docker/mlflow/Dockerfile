FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir --timeout 300 --retries 5 \
    "setuptools<81" "sqlalchemy<2.1" mlflow==2.14.1 psycopg2-binary==2.9.9
EXPOSE 5000
