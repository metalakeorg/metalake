# Q6's harness image: the three clients and the Python tools, pinned. The runner runs in it, and each client in a
# container of its own from it, in a network namespace whose counters hold that client's traffic alone (client-entry.sh):
#
#   docker build -t q6-harness eval/q6
#   docker run --rm q6-harness python runner.py --prereg preregistration.toml --log ... --out s3://... --catalog ...

FROM rust:1.99-bookworm AS tool
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY tool/Cargo.toml tool/Cargo.lock ./
COPY tool/src ./src
# The registry, the git checkout of MetaLake and the compiled dependencies stay in BuildKit's cache between builds.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q6-tool /usr/local/bin/q6-tool && strip /usr/local/bin/q6-tool

FROM maven:3.9-eclipse-temurin-21 AS spark
WORKDIR /src
COPY spark/ ./
RUN --mount=type=cache,target=/root/.m2 mvn -q -B package -DskipTests \
    && mkdir -p /opt/q6 && cp target/q6-spark.jar /opt/q6/ && cp -r target/lib /opt/q6/lib

FROM python:3.12-slim-bookworm
# nftables counts each client's bytes; docker's CLI lets the runner start the clients; procps is Spark's.
RUN apt-get update && apt-get install -y --no-install-recommends nftables docker.io procps && rm -rf /var/lib/apt/lists/*
COPY --from=eclipse-temurin:21-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH
WORKDIR /q6
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
COPY --from=spark /opt/q6 /opt/q6
COPY --from=tool /usr/local/bin/q6-tool /usr/local/bin/q6-tool
COPY client-entry.sh /usr/local/bin/client-entry.sh
COPY q6-spark.sh /usr/local/bin/q6-spark
RUN chmod +x /usr/local/bin/client-entry.sh /usr/local/bin/q6-spark
COPY preregistration.toml runner.py analyze.py ./
