FROM confluentinc/cp-kafka-connect:7.6.5

USER root
RUN curl -fsSL https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/2.5.4.Final/debezium-connector-mysql-2.5.4.Final-plugin.tar.gz \
    | tar -xz -C /usr/share/confluent-hub-components
USER appuser
