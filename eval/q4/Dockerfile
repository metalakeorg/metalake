# Q4's harness image, Q1's with Q1's q1-scan unchanged: q1-scan built for Linux, the Python tools pinned, and nftables for the network probe. The same
# image runs on the local stand-in and on the engine host in AWS; every run records its digest.
#
#   docker build -t q4-harness eval/q4
#   docker run -i --cap-add NET_ADMIN q4-harness scan --catalog ... --out ... --levels ... --query ...

FROM rust:1.94-bookworm AS build
# A few jobs at a time: DataFusion's crates outgrow a small Docker VM's memory when all of them compile at once.
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY scan/Cargo.toml scan/Cargo.lock ./
COPY scan/src ./src
# The registry, the git checkout of MetaLake and the compiled dependencies stay in BuildKit's cache between builds:
# a change to q1-scan compiles q1-scan alone, not the ~570 crates of 0.9.0's lockfile.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q1-scan /q1-scan && strip /q1-scan

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends nftables && rm -rf /var/lib/apt/lists/*
WORKDIR /q4
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
COPY --from=build /q1-scan /usr/local/bin/q1-scan
# The runner starts q1-scan's container beside its own, through the host's Docker socket.
COPY --from=docker:28.5.1-cli /usr/local/bin/docker /usr/local/bin/docker
COPY scan-entry.sh /usr/local/bin/scan
COPY preregistration.toml generate.py seed.py probes.py validate.py runner.py analyze.py ./
RUN chmod +x /usr/local/bin/scan
