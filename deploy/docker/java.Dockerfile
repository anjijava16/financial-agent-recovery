# Build context: repository root.  --build-arg MODULE=commit-gateway
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY contracts contracts
COPY services services
ARG MODULE
RUN mvn -q -B -pl services/${MODULE} -am -DskipTests package

FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 app
ARG MODULE
COPY --from=build /src/services/${MODULE}/target/app-exec.jar /app/app.jar
USER 10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/app.jar"]
