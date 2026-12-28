FROM rust:1.99-bookworm AS pass
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY pass/Cargo.toml pass/Cargo.lock ./
COPY pass/src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q7-pass /usr/local/bin/q7-pass && strip /usr/local/bin/q7-pass

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends nftables && rm -rf /var/lib/apt/lists/*
COPY --from=docker:28.5.1-cli /usr/local/bin/docker /usr/local/bin/docker
WORKDIR /q7
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
RUN python -c "import duckdb; duckdb.execute('install tpcds')"
ADD https://github.com/apache/datafusion.git#500744d5c25499055e3b2ca46b022bc425989203:datafusion/core/tests/tpc-ds /queries
COPY --from=pass /usr/local/bin/q7-pass /usr/local/bin/q7-pass
COPY pass-entry.sh /usr/local/bin/pass
RUN chmod +x /usr/local/bin/pass
COPY preregistration.toml seed.py compare.py director.py test_seed.py test_compare.py test_director.py ./
