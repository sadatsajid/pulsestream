# syntax=docker/dockerfile:1
FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace
COPY .mvn .mvn
COPY mvnw .
COPY streaming/pom.xml streaming/
COPY streaming/src streaming/src
RUN --mount=type=cache,target=/root/.m2 \
    ./mvnw -B -ntp -f streaming/pom.xml -Pflink-cluster -Dmaven.test.skip=true package

FROM flink:2.3.1-scala_2.12-java21
RUN install -d -o flink -g flink /opt/flink/postgres-write-metrics /opt/flink/plugins/s3-fs-hadoop \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/
COPY --from=build --chown=flink:flink /workspace/streaming/target/*-cluster.jar /opt/flink/usrlib/pulsestream.jar
