FROM maven:3.9-eclipse-temurin-21 AS java-base

FROM java-base AS build
WORKDIR /build
COPY pom.xml ./
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B package

FROM java-base AS runtime
WORKDIR /app
RUN groupadd -r chat && useradd -r -g chat chat
COPY --from=build /build/target/trpg-realtime.jar app.jar
USER chat
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
