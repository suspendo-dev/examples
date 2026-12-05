# Runtime image for the example. Build the distribution on the host first
# (`./gradlew installDist`) so the Suspendo 0.8.0-SNAPSHOT dependency is
# resolved from the host's Maven Local — it exists in no remote repository.
FROM eclipse-temurin:21-jre

WORKDIR /app
COPY build/install/queue-worker/ ./

EXPOSE 8080
ENTRYPOINT ["bin/queue-worker"]
