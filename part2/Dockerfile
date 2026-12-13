# Airflow 2.5.0 + Java + PySpark (final project, part 2)
FROM apache/airflow:2.5.0

# Java 17 is copied from the official Eclipse Temurin image (Debian bullseye apt repos are archived)
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"

USER airflow
RUN pip install --no-cache-dir pyspark==3.4.4
