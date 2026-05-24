# ── stage 1: build ──────────────────────────────────────────────────────────
# We run Maven inside a JDK image so the build is reproducible. The pom is
# copied first and dependencies are fetched separately from the source — this
# keeps the layer cached when only source files change.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace

COPY pom.xml .
RUN mvn -B -q dependency:go-offline

COPY src src
RUN mvn -B -q package -DskipTests

# ── stage 2: runtime ────────────────────────────────────────────────────────
# Only the runtime JRE + the fat jar ship to production. Final image is
# ~110 MB on alpine vs ~600 MB if we shipped the JDK + Maven cache.
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

COPY --from=build /workspace/target/*.jar app.jar

EXPOSE 8080
# MaxRAMPercentage lets the JVM size its heap to whatever memory the container
# is actually given — important on platforms like Fly.io where you might
# resize from 256MB to 1GB without rebuilding.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "app.jar"]
