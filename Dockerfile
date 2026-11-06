FROM rust:1.99.1-alpine3.24 AS build
RUN apk add --no-cache build-base linux-headers ca-certificates
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN set -eu; \
    target="$(rustc -vV | sed -n 's/^host: //p')"; \
    RUSTFLAGS="-C target-feature=+crt-static" cargo build --release --locked --target "$target" --bin pikachu-rs; \
    install -m 0755 "target/$target/release/pikachu-rs" /pikachu-rs; \
    strip /pikachu-rs; \
    readelf -lW /pikachu-rs > /tmp/elf-program-headers; \
    readelf -dW /pikachu-rs > /tmp/elf-dynamic-section; \
    ! grep -w INTERP /tmp/elf-program-headers && ! grep -w NEEDED /tmp/elf-dynamic-section

FROM scratch
LABEL org.opencontainers.image.title="pikachu-rs" \
      org.opencontainers.image.description="Deliver committed MySQL MINIMAL binlog changes to webhooks" \
      org.opencontainers.image.licenses="MIT"
COPY --from=build /pikachu-rs /usr/local/bin/pikachu-rs
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY LICENSE /usr/share/doc/pikachu-rs/LICENSE
WORKDIR /app
ENV CONFIG_PATH=/app/config.yaml TASKS_PATH=/app/tasks.yaml
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/pikachu-rs"]
