FROM rust:1.99-bookworm AS metalake
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY commit/Cargo.toml commit/Cargo.lock ./
COPY commit/src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q5-commit-m /usr/local/bin/q5-commit-m \
    && strip /usr/local/bin/q5-commit-m

FROM maven:3.9-eclipse-temurin-21 AS polaris
WORKDIR /src
COPY polaris/client/ ./
RUN --mount=type=cache,target=/root/.m2 mvn -q -B package -DskipTests && cp target/q5-commit-p.jar /q5-commit-p.jar

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends nftables docker.io && rm -rf /var/lib/apt/lists/*
COPY --from=eclipse-temurin:21-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH
WORKDIR /q5
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
COPY --from=metalake /usr/local/bin/q5-commit-m /usr/local/bin/q5-commit-m
COPY --from=polaris /q5-commit-p.jar /opt/q5/q5-commit-p.jar
COPY commit-entry.sh /usr/local/bin/commit-entry.sh
RUN chmod +x /usr/local/bin/commit-entry.sh
COPY preregistration.toml validate.py runner.py analyze.py ./
