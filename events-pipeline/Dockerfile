# Runtime image for the example. Build the distribution on the host first
# (`./gradlew installDist`) so the Suspendo 0.7.0-SNAPSHOT dependency is resolved
# on the host from Maven Local; the image only carries the installed app.
FROM eclipse-temurin:21-jre

WORKDIR /app
COPY build/install/events-pipeline/ ./

EXPOSE 8080
ENTRYPOINT ["bin/events-pipeline"]
