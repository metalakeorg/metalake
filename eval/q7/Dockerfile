# Q7's harness image, pinned: the load phase, and q7-pass, which runs one pass of the 99 queries.
#
#   docker build -t q7-harness eval/q7
#   docker run --rm q7-harness python seed.py generate --prereg preregistration.toml --out s3://... --work /work
#   docker run --rm --cap-add NET_ADMIN q7-harness pass run --case A --data s3://... --queries /queries ...

FROM rust:1.99-bookworm AS pass
ENV CARGO_BUILD_JOBS=4 CARGO_NET_GIT_FETCH_WITH_CLI=true
WORKDIR /src
COPY pass/Cargo.toml pass/Cargo.lock ./
COPY pass/src ./src
# The registry, the git checkout of MetaLake and the compiled dependencies stay in BuildKit's cache between builds.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/q7-pass /usr/local/bin/q7-pass && strip /usr/local/bin/q7-pass

FROM python:3.12-slim-bookworm
# nftables counts each pass's bytes; docker's CLI lets the director start the passes.
RUN apt-get update && apt-get install -y --no-install-recommends nftables && rm -rf /var/lib/apt/lists/*
COPY --from=docker:28.5.1-cli /usr/local/bin/docker /usr/local/bin/docker
WORKDIR /q7
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
# In the image, so that the generator is the one its archive's SHA-256 pins, not what DuckDB serves on the day.
RUN python -c "import duckdb; duckdb.execute('install tpcds')"
# The queries' text, from apache/datafusion at tag 55.2.0.
ADD https://github.com/apache/datafusion.git#500744d5c25499055e3b2ca46b022bc425989203:datafusion/core/tests/tpc-ds /queries
COPY --from=pass /usr/local/bin/q7-pass /usr/local/bin/q7-pass
COPY pass-entry.sh /usr/local/bin/pass
RUN chmod +x /usr/local/bin/pass
COPY preregistration.toml seed.py compare.py director.py test_seed.py test_compare.py test_director.py ./
