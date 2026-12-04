# Runtime image for the example. Build the distribution on the host first
# (`./gradlew installDist`) so the Suspendo 0.5.0 dependency is resolved on
# the host from Maven Central; the image only carries the installed app.
FROM eclipse-temurin:21-jre

WORKDIR /app
COPY build/install/update-roundtrip/ ./

EXPOSE 8080
ENTRYPOINT ["bin/update-roundtrip"]
