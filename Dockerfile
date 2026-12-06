# syntax=docker/dockerfile:1
FROM lukemathwalker/cargo-chef:0.1.78-rust-1.100 AS chef
WORKDIR /src

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
COPY --from=planner /src/recipe.json recipe.json
# Dependency layer: only changes when Cargo.lock / manifests change.
RUN cargo chef cook --release -p sluice --recipe-path recipe.json
COPY . .
RUN cargo build --release -p sluice --bin sluice \
 && mkdir -p /out/data && chown 65532:65532 /out/data

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /src/target/release/sluice /usr/local/bin/sluice
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
WORKDIR /data
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/sluice"]
CMD ["serve"]
