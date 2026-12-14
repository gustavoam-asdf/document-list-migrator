FROM rust:1.99.1-slim-trixie AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked --bin document-list-migrator \
 && strip target/release/document-list-migrator

# Misma base que la imagen de Bun (Debian 13). El ordenamiento es propio: no depende de `sort`.
FROM debian:13.6-slim AS release
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*

RUN groupadd --system --gid 1001 migrator-user \
 && useradd --system --uid 1001 --gid migrator-user --no-create-home migrator-user

WORKDIR /app
COPY --from=build /build/target/release/document-list-migrator /usr/local/bin/document-list-migrator
RUN mkdir -p /app/files && chown -R migrator-user:migrator-user /app/files

USER migrator-user
ENTRYPOINT ["document-list-migrator"]
