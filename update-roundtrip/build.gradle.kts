plugins {
    kotlin("jvm") version "2.4.21"
    kotlin("plugin.serialization") version "2.4.21"
    application
}

repositories {
    // Updates-with-result are unreleased: this build resolves the suspendo-*:
    // 0.5.0-SNAPSHOT artifacts from Maven Local, published from the library
    // repository with `./gradlew publishToMavenLocal` (see README).
    mavenLocal()
    mavenCentral()
}

dependencies {
    implementation("io.github.suspendo-dev:suspendo-core:0.5.0-SNAPSHOT")
    implementation("io.github.suspendo-dev:suspendo-postgres:0.5.0-SNAPSHOT")
    implementation("io.github.suspendo-dev:suspendo-ktor:0.5.0-SNAPSHOT")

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
    mainClass = "dev.suspendo.examples.updateroundtrip.MainKt"
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}
