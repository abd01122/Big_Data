FROM apache/spark:4.0.1

USER root

# Py4J DriverManager calls cannot see jars loaded via --packages, so keep the
# driver on the JVM classpath for the raw JDBC writes in streaming_job.py.
ARG POSTGRES_JDBC_VERSION=42.7.4
RUN curl -fsSL \
      -o "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
    && test -s "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar"

USER spark
