# Runtime image for the example. Build the distribution on the host first
# (`./gradlew installDist`) so the Suspendo 0.3.0-SNAPSHOT dependency is
# resolved from the host's Maven Local — it exists in no remote repository.
FROM eclipse-temurin:21-jre

WORKDIR /app
COPY build/install/approval-gate/ ./

EXPOSE 8080
ENTRYPOINT ["bin/approval-gate"]
