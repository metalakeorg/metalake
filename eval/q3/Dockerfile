FROM rust:1.99-bookworm AS build
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY load/Cargo.toml load/Cargo.lock ./
COPY load/src ./src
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
