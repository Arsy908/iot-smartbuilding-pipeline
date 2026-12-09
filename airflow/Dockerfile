# syntax=docker/dockerfile:1
# =============================================================================
# Apache Airflow 2.10.4 (Python 3.10 - sama dengan spark-worker!)
# Dilengkapi OpenJDK 17 + PySpark 3.5.3 + JAR S3A & Postgres agar bisa
# menjalankan `spark-submit --master spark://spark-master:7077` langsung
# tanpa perlu mount /var/run/docker.sock (lebih aman).
# =============================================================================
FROM apache/airflow:2.10.4-python3.10

USER root
ARG MAVEN=https://repo1.maven.org/maven2

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/default-java \
 && mkdir -p /opt/spark-jars

# JAR connector (versi identik dengan spark/Dockerfile)
ADD --chmod=644 ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark-jars/
ADD --chmod=644 ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark-jars/
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark-jars/

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
RUN pip install --no-cache-dir \
    pyspark==3.5.3 \
    boto3==1.35.99
