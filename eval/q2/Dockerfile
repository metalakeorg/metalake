# Q2's harness image: q2-plan built for Linux, the Python tools pinned, and nftables for the byte counters. The same
# image runs on the local stand-in and on the engine host in AWS; every session records its digest. Each run is one
# container of it, whose entry (plan-entry.sh) counts that run's bytes:
#
#   docker build -t q2-harness eval/q2
#   docker run --rm --cap-add NET_ADMIN q2-harness run --case M --size 1000 --query pruned --out ... --catalog ...
#   docker run --rm --entrypoint q2-plan q2-harness seed --size 1000 --out ... --catalog ...

FROM rust:1.99-bookworm AS build
# A few jobs at a time: DataFusion's and Delta's crates outgrow a small Docker VM's memory when all compile at once.
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY plan/Cargo.toml plan/Cargo.lock ./
COPY plan/src ./src
# The registry, the git checkout of MetaLake and the compiled dependencies stay in BuildKit's cache between builds.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q2-plan /q2-plan && strip /q2-plan

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends nftables && rm -rf /var/lib/apt/lists/*
WORKDIR /q2
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
COPY --from=build /q2-plan /usr/local/bin/q2-plan
# The runner starts each run's container beside its own, through the host's Docker socket.
COPY --from=docker:28.5.1-cli /usr/local/bin/docker /usr/local/bin/docker
COPY plan-entry.sh /usr/local/bin/plan-entry
COPY preregistration.toml probes.py validate.py runner.py analyze.py ./
RUN chmod +x /usr/local/bin/plan-entry
ENTRYPOINT ["plan-entry"]
