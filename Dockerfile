FROM node:24-slim AS console-build
WORKDIR /src/console
COPY console/package.json console/package-lock.json ./
RUN npm ci
COPY console/ ./
RUN npm run build

FROM rust:1.100.1-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake pkg-config && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
COPY --from=console-build /src/console/dist /src/console/dist
# Use the image toolchain without installing the editor and CI components.
RUN cargo +${RUST_VERSION} build --release --locked --bin rustflux

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && install -d -o 65532 -g 65532 /var/lib/rustflux
COPY --from=build /src/target/release/rustflux /usr/local/bin/rustflux
WORKDIR /var/lib/rustflux
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/rustflux"]
CMD ["all"]
