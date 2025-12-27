FROM apache/spark:3.5.3

USER root

RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/spark-jars-extra && \
    curl -L -o /opt/spark-jars-extra/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -L -o /opt/spark-jars-extra/aws-java-sdk-bundle-1.12.760.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.760/aws-java-sdk-bundle-1.12.760.jar && \
    cp /opt/spark-jars-extra/*.jar /opt/spark/jars/

# кладём metrics.properties в конфиг спарка
COPY metrics.properties /opt/spark/conf/metrics.properties
ENV SPARK_CONF_DIR=/opt/spark/conf

RUN mkdir -p /home/spark/.ivy2/cache && \
    chown -R 185:185 /home/spark

USER 185
