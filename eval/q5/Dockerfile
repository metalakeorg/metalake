# Q5's harness image: both clients and the Python tools, pinned. The same image runs on the local stand-in and on the
# engine host in AWS; every session records its digest. The runner runs in it, and each client in a container of its
# own from it, in a network namespace whose counters hold that client's traffic alone (commit-entry.sh):
#
#   docker build -t q5-harness eval/q5
#   docker run --rm q5-harness python runner.py --prereg preregistration.toml --log ... --catalog ... --polaris-uri ...
#   docker run --rm --cap-add NET_ADMIN q5-harness commit-entry.sh q5-commit-m run --catalog ... --k 10 ...

FROM rust:1.99-bookworm AS metalake
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY commit/Cargo.toml commit/Cargo.lock ./
COPY commit/src ./src
# The registry, the git checkout of MetaLake and the compiled dependencies stay in BuildKit's cache between builds.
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
# nftables counts each client's bytes; docker's CLI lets the runner start the clients.
RUN apt-get update && apt-get install -y --no-install-recommends nftables docker.io && rm -rf /var/lib/apt/lists/*
# The JRE P's client was built for: Temurin 21, as the build stage's.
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
