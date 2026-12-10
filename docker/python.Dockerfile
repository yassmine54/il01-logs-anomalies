FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir confluent-kafka==2.6.1 boto3==1.35.90
WORKDIR /workspace
