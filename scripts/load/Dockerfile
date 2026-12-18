# Linux runner for the disposable sustained-load trial.
FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake clang
WORKDIR /work
COPY Cargo.toml Cargo.lock README.md ./
COPY crates crates
COPY site/content/docs site/content/docs
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/work/target \
    cargo build --locked -p rustcdc-server --release --no-default-features --features postgres --bin rustcdc && cp target/release/rustcdc /rustcdc

FROM python:3.13-slim-bookworm
RUN pip install --no-cache-dir confluent-kafka==2.16.2 orjson==3.13.0 psutil==7.2.2 psycopg==3.3.10 psycopg-binary==3.3.10
COPY --from=build /rustcdc /usr/local/bin/rustcdc
