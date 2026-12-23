# Kafka Connect con el conector de PostgreSQL de Debezium
FROM apache/kafka:4.3.1

ARG DEBEZIUM=3.7.1.Final

# Si el archivo descargado no coincide con el checksum, la construcción se detiene
ADD --checksum=sha256:0b2ec2bb5b84dacf4501773aca754bba05c299ca2ae278985f1af260460af955 --chown=appuser \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM}/debezium-connector-postgres-${DEBEZIUM}-plugin.tar.gz \
    /tmp/debezium.tar.gz

USER root
RUN mkdir /opt/conectores && tar -xzf /tmp/debezium.tar.gz -C /opt/conectores && rm /tmp/debezium.tar.gz
USER appuser

COPY connect.properties /opt/connect.properties
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect.properties"]