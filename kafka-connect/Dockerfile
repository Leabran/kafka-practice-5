FROM confluentinc/cp-kafka-connect:7.7.1

USER root

ARG DEBEZIUM_VERSION=2.5.4.Final
ARG JMX_EXPORTER_VERSION=0.15.0

# Скачиваем Debezium PostgreSQL Connector и JMX Exporter при сборке образа.
# Так проект не зависит от заранее скачанных вручную архивов.
RUN mkdir -p /etc/kafka-connect/jars /opt \
    && curl -fsSL "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
       | tar -xz -C /etc/kafka-connect/jars \
    && curl -fsSL -o "/opt/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
       "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
    && chmod 644 "/opt/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"

# Правила преобразования JMX-метрик Kafka Connect и Debezium в формат Prometheus.
COPY kafka-connect.yml /opt/kafka-connect.yml
