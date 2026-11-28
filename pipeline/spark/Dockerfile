# syntax=docker/dockerfile:1.4
# =====================================================================
#  Project Spark image (used by spark-master, spark-worker1/2)
#
#  Official Apache Spark image (Python 3 included) + connectors
#  downloaded from Maven Central at build time:
#    - Kafka         : reads the security-logs topic
#    - Cassandra     : writes to the security keyspace
#    - Elasticsearch : writes to the security-* indices
#
#  The connectors are baked into the image: spark-submit needs neither
#  --packages nor Internet access at run time.
# =====================================================================
ARG SPARK_IMAGE_TAG=3.5.3-scala2.12-java17-python3-ubuntu
FROM apache/spark:${SPARK_IMAGE_TAG}

ARG SPARK_VERSION=3.5.3
ARG SCALA_BINARY_VERSION=2.12
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG CASSANDRA_CONNECTOR_VERSION=3.5.1
ARG ES_SPARK_VERSION=8.15.3

ARG MAVEN=https://repo1.maven.org/maven2

USER root

# --- Kafka connector (Structured Streaming) and its dependencies ---
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY_VERSION}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY_VERSION}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar /opt/spark/jars/

# --- Cassandra connector ("assembly" build: dependencies included) ---
ADD --chmod=644 ${MAVEN}/com/datastax/spark/spark-cassandra-connector-assembly_${SCALA_BINARY_VERSION}/${CASSANDRA_CONNECTOR_VERSION}/spark-cassandra-connector-assembly_${SCALA_BINARY_VERSION}-${CASSANDRA_CONNECTOR_VERSION}.jar /opt/spark/jars/

# --- Elasticsearch connector (same version as Elasticsearch) ---
ADD --chmod=644 ${MAVEN}/org/elasticsearch/elasticsearch-spark-30_${SCALA_BINARY_VERSION}/${ES_SPARK_VERSION}/elasticsearch-spark-30_${SCALA_BINARY_VERSION}-${ES_SPARK_VERSION}.jar /opt/spark/jars/

# Working directories owned by the spark user (uid 185):
#  - checkpoint : Kafka offsets + aggregation state (shared volume)
#  - work       : executor directory on the workers
#  - app        : detection.py script (mounted read-only)
RUN mkdir -p /opt/spark/checkpoint /opt/spark/work /opt/spark/app /opt/spark/conf \
 && chown -R spark:spark /opt/spark/checkpoint /opt/spark/work /opt/spark/app

COPY --chown=spark:spark conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY --chown=spark:spark conf/log4j2.properties  /opt/spark/conf/log4j2.properties

USER spark
WORKDIR /opt/spark

# 7077: master — 8080: master UI — 8081: worker UI — 4040: driver UI
EXPOSE 7077 8080 8081 4040
