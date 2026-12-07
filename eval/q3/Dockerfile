# Q3's harness image: q3-load built for Linux and the Python tools pinned. The same image runs on the local stand-in
# and on the engine host in AWS; every session records its digest. The runner runs in it, and q3-load beside it:
#
#   docker build -t q3-harness eval/q3
#   docker run --rm q3-harness python runner.py --prereg preregistration.toml --log ... --catalog ... --probe ...
#   docker run --rm q3-harness q3-load sweep --curve B --sweep 1 --catalog ... --schema ... --probe ... --out ...

FROM rust:1.99-bookworm AS build
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY load/Cargo.toml load/Cargo.lock ./
COPY load/src ./src
# The registry, the git checkout of MetaLake and the compiled dependencies stay in BuildKit's cache between builds.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q3-load /usr/local/bin/q3-load && strip /usr/local/bin/q3-load

FROM python:3.12-slim-bookworm
WORKDIR /q3
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
COPY --from=build /usr/local/bin/q3-load /usr/local/bin/q3-load
COPY preregistration.toml demand.json validate.py runner.py analyze.py ./
