FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /converter
COPY infra/connect/converter/pom.xml ./
COPY infra/connect/converter/src ./src
RUN mvn -B -q package -DskipTests
FROM debezium/connect:2.6
COPY --from=build /converter/target/custom-converters-1.0.0.jar /kafka/connect/debezium-connector-postgres/custom-converters-1.0.0.jar
