# ── Stage 1: Build ──────────────────────────
FROM maven:3.9.4-eclipse-temurin-17 AS builder

# Set working directory inside container
WORKDIR /kafka-demo

# Copy pom.xml first (caches dependencies layer)
COPY pom.xml .

# Download dependencies (cached if pom.xml unchanged)
RUN mvn dependency:go-offline

# Copy source code
COPY src ./src

# Build the jar
RUN mvn clean package

# ── Stage 1: Build Finished ──────────────────────────

# ── Stage 2: Run ──────────────────────────

FROM eclipse-temurin:17-jre-alpine

WORKDIR /kafka-demo

# Copy jar from build stage

COPY --from=builder /kafka-demo/target/*.jar kafka-demo.jar

COPY test-files/sample-50-MB-pdf-file.pdf /kafka-demo/test-files/

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "kafka-demo.jar"]
