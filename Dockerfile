FROM apache/airflow:2.10.3-python3.11

USER root

# Install OpenJDK 17 (required for PySpark) and curl for pre-baking S3A JARs
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Pre-bake Hadoop AWS & AWS SDK JARs matching PySpark 3.5.3 (Hadoop 3.3.4) to avoid runtime downloads
RUN SPARK_JARS_DIR=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") \
    && curl -fSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
       -o "${SPARK_JARS_DIR}/hadoop-aws-3.3.4.jar" \
    && curl -fSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
       -o "${SPARK_JARS_DIR}/aws-java-sdk-bundle-1.12.262.jar"

# Pre-install DuckDB httpfs extension inside the image
RUN python -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL httpfs;')"

WORKDIR /opt/airflow