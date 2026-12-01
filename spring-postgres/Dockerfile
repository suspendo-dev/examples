# Runtime image for the example. Build the fat jar on the host first
# (`./gradlew bootJar`) so the Suspendo 0.2.0-SNAPSHOT dependency is
# resolved from the host's Maven Local — it exists in no remote repository.
FROM eclipse-temurin:21-jre

WORKDIR /app
COPY build/libs/spring-postgres.jar app.jar

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
