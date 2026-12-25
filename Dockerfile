FROM python:3.12-slim-bookworm
# Spark a besoin de Java
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /application
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# Télécharge le connecteur Kafka de Spark pendant la construction de l'image
RUN python -c "from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1').getOrCreate().stop()"
COPY . .
