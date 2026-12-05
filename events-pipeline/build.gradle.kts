plugins {
    kotlin("jvm") version "2.4.21"
    kotlin("plugin.serialization") version "2.4.21"
    application
}

repositories {
    // The outbound events API ships in Suspendo 0.7.0-SNAPSHOT — unreleased at the
    // time of this example, so the pins resolve from Maven Local, populated with
    // `./gradlew publishToMavenLocal` in a suspendo repository checkout (see README).
    // At the 0.7.0 release the three versions flip to Maven Central and the
    // `mavenLocal()` line goes away (the update-roundtrip pattern).
    mavenLocal()
    mavenCentral()
}

dependencies {
    implementation("io.github.suspendo-dev:suspendo-core:0.7.0-SNAPSHOT")
    implementation("io.github.suspendo-dev:suspendo-postgres:0.7.0-SNAPSHOT")
    implementation("io.github.suspendo-dev:suspendo-ktor:0.7.0-SNAPSHOT")

    implementation("io.ktor:ktor-server-core:3.6.2")
    implementation("io.ktor:ktor-server-netty:3.6.2")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.13.0")
    implementation("ch.qos.logback:logback-classic:1.5.21")

    testImplementation("io.kotest:kotest-runner-junit5:6.2.7")
    testImplementation("io.kotest:kotest-assertions-core:6.2.7")
    testImplementation("org.testcontainers:postgresql:1.21.4")
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass = "dev.suspendo.examples.eventspipeline.MainKt"
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}
