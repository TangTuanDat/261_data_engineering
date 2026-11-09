# FastAPI service: reads Cassandra and queries Gold through the Spark Thrift Server.
# Build context: src/backend.
FROM python:3.11-slim

WORKDIR /opt/backend
COPY api/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY oulad/ /opt/backend/oulad/
ENV PYTHONPATH=/opt/backend

EXPOSE 8000
CMD ["uvicorn", "oulad.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
