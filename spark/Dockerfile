# syntax=docker/dockerfile:1
# =============================================================================
# Image Spark untuk cluster standalone (master, worker, driver streaming/batch)
# Semua dependency (connector Kafka, S3A, JDBC) di-bake ke image agar tidak
# perlu download saat runtime (reproducible & bisa jalan offline).
# =============================================================================
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
ARG MAVEN=https://repo1.maven.org/maven2

# Kafka connector untuk Structured Streaming
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
# S3A connector untuk data lake (MinIO/Silo, kompatibel AWS S3)
ADD --chmod=644 ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
# JDBC driver PostgreSQL
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/

RUN pip install --no-cache-dir psycopg2-binary==2.9.10 prometheus-client==0.21.1 requests==2.32.3 \
 && mkdir -p /opt/spark/checkpoints /opt/spark-apps \
 && chown -R spark:spark /opt/spark/checkpoints

ENV TZ=UTC \
    PYSPARK_PYTHON=python3
USER spark
WORKDIR /opt/spark-apps
