FROM maven:3.9.13-eclipse-temurin-21-noble AS build

WORKDIR /workspace
COPY pom.xml .
COPY src ./src
RUN mvn -B -DskipTests package

FROM eclipse-temurin:21-jre-noble AS runtime

WORKDIR /app
COPY --from=build --chown=10001:10001 /workspace/target/music-0.0.1-SNAPSHOT.jar /app/app.jar
USER 10001:10001

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
