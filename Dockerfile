FROM eclipse-temurin:11-jre-jammy

ENV FLINK_HOME=/opt/flink
ENV PATH=$FLINK_HOME/bin:$PATH
ENV TZ=UTC

# 官方 Flink 二进制包（scripts/fetch-flink.sh 下载并校验 sha512）
COPY lib/flink-1.17.2-bin-scala_2.12.tgz /tmp/flink.tgz
RUN tar xzf /tmp/flink.tgz -C /opt \
 && ln -s /opt/flink-1.17.2 /opt/flink \
 && rm /tmp/flink.tgz \
 && mkdir -p /opt/flink/checkpoints /opt/paimon

# Paimon 0.8.0 + MySQL CDC 2.4.2 + JDBC connector + MySQL driver
COPY lib/*.jar /opt/flink/lib/
# 自定义 UDF（scripts/build-udf.sh 产出）
COPY udf/build/taxi-udf.jar /opt/flink/lib/

COPY infra/flink/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

WORKDIR /opt/flink
EXPOSE 8081 6123
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["jobmanager"]
