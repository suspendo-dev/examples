plugins {
    kotlin("jvm") version "2.4.21"
    kotlin("plugin.spring") version "2.4.21"
    kotlin("plugin.serialization") version "2.4.21"
    id("org.springframework.boot") version "3.5.16"
    id("io.spring.dependency-management") version "1.1.7"
}

// Spring Boot 3.5's BOM manages older kotlinx versions; align with the
// versions suspendo 0.2.0 is compiled against.
extra["kotlin-coroutines.version"] = "1.11.0"
extra["kotlinx-serialization.version"] = "1.13.0"

repositories {
    mavenCentral()
    // Released Suspendo versions resolve from Maven Central; `mavenLocal()`
    // lets the example build against unreleased library sources published
    // with `./gradlew publishToMavenLocal` in the suspendo repository (see README).
    mavenLocal()
}

// The Suspendo version this example documents. `./gradlew -PsuspendoVersion=…`
// builds the example against another version — CI builds every example both
// as documented and against the library's main (published to Maven Local).
val suspendoVersion: String = providers.gradleProperty("suspendoVersion").getOrElse("0.11.0")

dependencies {
    implementation("io.github.suspendo-dev:suspendo-core:$suspendoVersion")
    implementation("io.github.suspendo-dev:suspendo-postgres:$suspendoVersion")
    implementation("io.github.suspendo-dev:suspendo-spring-boot-starter:$suspendoVersion")

    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.13.0")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("io.kotest:kotest-runner-junit5:6.2.7")
    testImplementation("io.kotest:kotest-assertions-core:6.2.7")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.testcontainers:postgresql:1.21.4")
}

kotlin {
    jvmToolchain(21)
}

tasks.named<org.springframework.boot.gradle.tasks.bundling.BootJar>("bootJar") {
    archiveFileName.set("spring-postgres.jar")
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}
