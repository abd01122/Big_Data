FROM apache/spark:4.0.1

USER root

# The PostgreSQL JDBC driver is used in two ways:
#   1. DataFrameWriter.format("jdbc") for the staging loads.
#   2. Direct java.sql.DriverManager calls from streaming_job.py for the
#      INSERT ... ON CONFLICT statements.
#
# Spark's --packages option puts the driver in the user classloader, which is
# visible to the JDBC data source but NOT to Class.forName/DriverManager calls
# made through Py4J. Baking the jar into /opt/spark/jars puts it on the JVM
# system classpath, so both paths see the same driver.
ARG POSTGRES_JDBC_VERSION=42.7.4
RUN curl -fsSL \
      -o "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
    && test -s "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar"

USER spark
