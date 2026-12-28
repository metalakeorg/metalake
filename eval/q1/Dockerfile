FROM rust:1.94-bookworm AS build
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY scan/Cargo.toml scan/Cargo.lock ./
COPY scan/src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q1-scan /q1-scan && strip /q1-scan

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends nftables && rm -rf /var/lib/apt/lists/*
WORKDIR /q1
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
COPY --from=build /q1-scan /usr/local/bin/q1-scan
COPY --from=docker:28.5.1-cli /usr/local/bin/docker /usr/local/bin/docker
COPY scan-entry.sh /usr/local/bin/scan
COPY preregistration.toml generate.py seed.py probes.py validate.py runner.py analyze.py ./
RUN chmod +x /usr/local/bin/scan
