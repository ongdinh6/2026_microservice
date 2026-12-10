# syntax=docker/dockerfile:1
# MỘT Dockerfile cho MỌI service; chọn service bằng build arg MODULE:
#   docker build --build-arg MODULE=order-service -t minishop/order-service .
# Compose (--profile app) truyền MODULE cho từng service. Không cần Java/Maven trên máy build.

# ---- 1. Build: cả repo được build 1 LẦN, các service dùng chung stage này (cache) ----
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY . .
# cache mount: thư viện Maven được giữ lại giữa các lần build, không nằm trong image.
# Test KHÔNG chạy ở đây (Testcontainers cần Docker) — chạy ở `./mvnw verify` / CI.
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q package -DskipTests

# ---- 2. Tách jar thành layer: thư viện (ít đổi) nằm riêng với code (hay đổi) ----
FROM eclipse-temurin:21-jre-alpine AS layers
ARG MODULE
WORKDIR /work
COPY --from=build /src/${MODULE}/target/${MODULE}-*.jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --destination extracted

# ---- 3. Runtime: chỉ có JRE + app, chạy bằng user thường (không phải root) ----
FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S app && adduser -S -G app app
WORKDIR /app
COPY --from=layers /work/extracted/dependencies/ ./
COPY --from=layers /work/extracted/spring-boot-loader/ ./
COPY --from=layers /work/extracted/snapshot-dependencies/ ./
COPY --from=layers /work/extracted/application/ ./
USER app
# Heap = 75% giới hạn RAM của container (mem_limit trong compose)
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
# Dạng exec (mảng): java là PID 1 → nhận SIGTERM → graceful shutdown → consumer rời group sạch sẽ (Lab 01, B4)
ENTRYPOINT ["java", "-jar", "app.jar"]
