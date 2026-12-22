# The benchmark image (docs/iroh.md, Benchmarks): pi-env built with `bench` (which implies `iroh`), stock iroh-relay,
# Node for the TypeScript client and the fake Radius, and the tools the routers need. Every container runs it.
#
# Built by up.sh from a tar of packages/env (daemon sources and package.json only), so target/ and node_modules never
# enter the context. The legacy builder has no cache mounts: dependencies get a layer of their own instead.

FROM rust:1.100.1-slim-bookworm AS relay
RUN cargo install iroh-relay@=1.7.0 --features server --locked --root /out

FROM rust:1.100.1-slim-bookworm AS daemon
WORKDIR /env/daemon
COPY package.json /env/package.json
COPY daemon/Cargo.toml daemon/Cargo.lock daemon/rust-toolchain.toml daemon/build.rs ./
# Dependencies first, against a stub, so changing the sources rebuilds only pi-env.
RUN mkdir src && echo 'fn main() {}' > src/main.rs \
	&& cargo build --release --locked && cargo build --release --locked --features bench \
	&& rm -rf src
COPY daemon/src ./src
# Three release builds for the size comparison (`bench` implies `iroh`); the last one is the image's pi-env.
RUN touch src/main.rs && size() { stat -c %s target/release/pi-env; } \
	&& cargo build --release --locked && default=$(size) \
	&& touch src/main.rs && cargo build --release --locked --features iroh && iroh=$(size) \
	&& touch src/main.rs && cargo build --release --locked --features bench && bench=$(size) \
	&& printf '{"pi-env (default)": %s, "pi-env (iroh)": %s, "pi-env (iroh,bench)": %s}\n' \
		"$default" "$iroh" "$bench" > /env/binary-sizes.json

FROM node:24-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
		iproute2 iptables conntrack openssh-server openssl procps iputils-ping ca-certificates \
	&& rm -rf /var/lib/apt/lists/* \
	&& mkdir -p /run/sshd
COPY --from=relay /out/bin/iroh-relay /usr/local/bin/iroh-relay
COPY --from=daemon /env/daemon/target/release/pi-env /usr/local/bin/pi-env
COPY --from=daemon /env/binary-sizes.json /binary-sizes.json
# The repository is mounted at /pi, and bench/docker at /bench (generated keys and certificates in /bench/run).
WORKDIR /pi/packages/env
CMD ["sleep", "infinity"]
