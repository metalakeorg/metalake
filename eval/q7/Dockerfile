# Q7's harness image, pinned:
#
#   docker build -t q7-harness eval/q7
#   docker run --rm q7-harness python seed.py generate --prereg preregistration.toml --out s3://... --work /work

FROM python:3.12-slim-bookworm
WORKDIR /q7
COPY requirements.txt .
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt
# In the image, so that the generator is the one its archive's SHA-256 pins, not what DuckDB serves on the day.
RUN python -c "import duckdb; duckdb.execute('install tpcds')"
COPY preregistration.toml seed.py test_seed.py ./
