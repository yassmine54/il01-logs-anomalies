FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*     && mkdir -p /state && chown airflow:root /state
USER airflow
RUN pip install --no-cache-dir 'apache-airflow==2.10.5' 'pyspark==3.5.3' 'psycopg2-binary==2.9.10' 'numpy==1.26.4'
ENV PYSPARK_PYTHON=python3
