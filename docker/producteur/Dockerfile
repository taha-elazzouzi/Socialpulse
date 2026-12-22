FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir confluent-kafka==2.4.0 websocket-client==1.8.0
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
WORKDIR /app
CMD ["python", "-m", "socialpulse.ingestion.producteur"]
