plugins {
    kotlin("jvm") version "2.4.21"
    application
}

repositories {
    mavenCentral()
    // Released Suspendo versions resolve from Maven Central; `mavenLocal()`
    // lets the example build against unreleased library sources published
    // with `./gradlew publishToMavenLocal` in the suspendo repository.
    mavenLocal()
}

// The Suspendo version this example documents. `./gradlew -PsuspendoVersion=…`
// builds the example against another version — CI builds every example both
// as documented and against the library's main (published to Maven Local).
val suspendoVersion: String = providers.gradleProperty("suspendoVersion").getOrElse("0.11.0")

dependencies {
    implementation("io.github.suspendo-dev:suspendo-core:$suspendoVersion")
    implementation("io.github.suspendo-dev:suspendo-sqlite:$suspendoVersion")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("ch.qos.logback:logback-classic:1.5.21")

    testImplementation("io.kotest:kotest-runner-junit5:6.2.7")
    testImplementation("io.kotest:kotest-assertions-core:6.2.7")
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass = "dev.suspendo.examples.sqlitequickstart.MainKt"
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}
