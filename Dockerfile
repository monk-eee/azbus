FROM rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates/ crates/
RUN cargo build --locked --release -p azbus --bin azbus \
    && install -d -m 0700 /data

FROM scratch AS linux-binary
COPY --from=build /build/target/release/azbus /azbus

FROM mcr.microsoft.com/azurelinux/distroless/base:3.0@sha256:84b96d08965f8a5ecd638076e9dc2e3e11ba306b980a6ab8882dd8110b08170a
LABEL org.opencontainers.image.source="https://github.com/monk-eee/azbus"
LABEL org.opencontainers.image.licenses="MIT OR Apache-2.0"
COPY --from=linux-binary /azbus /usr/local/bin/azbus
COPY --from=build --chown=65532:65532 /data /data
COPY LICENSE-MIT LICENSE-APACHE /licenses/
WORKDIR /data
USER 65532:65532
EXPOSE 10040 10041 10042
ENTRYPOINT ["/usr/local/bin/azbus"]
CMD ["serve", "--bind", "0.0.0.0", "--amqp-port", "10040", "--http-port", "10041", "--admin-port", "10042", "--in-memory"]
