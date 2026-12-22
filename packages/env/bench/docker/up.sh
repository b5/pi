#!/bin/sh
# The benchmark topology (docs/iroh.md, Benchmarks), with plain docker commands (no compose needed):
#
#   lan_a 10.98.1.0/24              wan 10.99.0.0/24                      lan_b 10.98.2.0/24
#   client .10 ── .2 nat_a .10/.11 ──── relay .2 ──── .20 nat_b .2 ── .10 agent
#                                  fake Radius https :9443 (admin :8788), iroh-relay https :8443, QUIC :7842
#
# Both routers NAT their side and drop unsolicited UDP from the wan (net.sh init); nat_a SNATs to 10.99.0.10 (or .11
# after `net.sh rebind`), nat_b masquerades and forwards tcp/22 to the agent for the ssh cell. The agent enrolls with
# the fake Radius over TLS, runs its iroh endpoint on UDP 7843 with the local relay, and sshd; the client's iroh key is allowed
# over the owner's Radius channel. Every container mounts the repository at /pi and bench/docker at /bench; generated
# keys, certificates and logs go to /bench/run. The run's description is /bench/.env.json, the release builds' sizes
# /bench/.binary-sizes.json.
#
#   bench/docker/up.sh                  build the image, then (re)create everything
#   SKIP_BUILD=1 bench/docker/up.sh     reuse the image
#   bench/docker/up.sh down             remove everything
set -eu

here=$(cd "$(dirname "$0")" && pwd)
env_dir=$(cd "$here/../.." && pwd)
repo=$(cd "$env_dir/../.." && pwd)
image=pi-env-bench
containers="pib_client pib_nat_a pib_agent pib_nat_b pib_relay"

down() {
	docker rm -f $containers >/dev/null 2>&1 || true
	for network in pib_lan_a pib_lan_b pib_wan; do docker network rm "$network" >/dev/null 2>&1 || true; done
}

if [ "${1:-}" = down ]; then
	down
	exit 0
fi

if [ "${SKIP_BUILD:-}" != 1 ]; then
	echo "building $image" >&2
	# Only what the image is built from: no target/, no node_modules.
	tar -C "$env_dir" -cf - --exclude daemon/target package.json daemon/Cargo.toml daemon/Cargo.lock \
		daemon/rust-toolchain.toml daemon/build.rs daemon/src bench/docker/Dockerfile |
		docker build -q -f bench/docker/Dockerfile -t "$image" - >/dev/null
fi
docker run --rm "$image" cat /binary-sizes.json > "$here/.binary-sizes.json"

down
rm -rf "$here/run" "$here/.env.json"
mkdir -p "$here/run"
docker network create --subnet 10.98.1.0/24 pib_lan_a >/dev/null
docker network create --subnet 10.98.2.0/24 pib_lan_b >/dev/null
docker network create --subnet 10.99.0.0/24 pib_wan >/dev/null

# run <name> <network> <ip> [docker run options]: a container of the image.
run() {
	name=$1 network=$2 ip=$3
	shift 3
	docker run -d --name "pib_$name" --hostname "$name" --cap-add NET_ADMIN --network "$network" --ip "$ip" \
		-v "$repo:/pi" -v "$here:/bench" "$@" "$image" >/dev/null
}
on() {
	container=$1
	shift
	docker exec "pib_$container" sh -c "$*"
}

# The relay: a CA and its certificate for 10.99.0.2 (DER for iroh's `relayCa`), the fake Radius, iroh-relay.
run relay pib_wan 10.99.0.2
on relay '
	set -e
	cd /bench/run
	openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 -subj /CN=bench-ca \
		-keyout ca.key -out ca.pem 2>/dev/null
	openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=10.99.0.2 \
		-keyout relay.key -out relay.csr 2>/dev/null
	printf "subjectAltName=IP:10.99.0.2,DNS:relay.bench\nbasicConstraints=CA:FALSE\n" > relay.ext
	openssl x509 -req -in relay.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 -extfile relay.ext \
		-out relay.pem 2>/dev/null
	openssl x509 -in ca.pem -outform der -out ca.der
	cat > relay.toml <<EOF
enable_relay = true
http_bind_addr = "0.0.0.0:8080"
enable_quic_addr_discovery = true
enable_metrics = false

[tls]
https_bind_addr = "0.0.0.0:8443"
quic_bind_addr = "0.0.0.0:7842"
cert_mode = "Manual"
manual_cert_path = "/bench/run/relay.pem"
manual_key_path = "/bench/run/relay.key"
EOF
'
docker exec -d pib_relay sh -c 'node /pi/packages/env/bench/relay-server.ts > /bench/run/radius.log 2>&1'
docker exec -d pib_relay sh -c 'iroh-relay --config-path /bench/run/relay.toml > /bench/run/iroh-relay.log 2>&1'

# The routers.
run nat_a pib_lan_a 10.98.1.2 --sysctl net.ipv4.ip_forward=1
docker network connect --ip 10.99.0.10 pib_wan pib_nat_a
run nat_b pib_lan_b 10.98.2.2 --sysctl net.ipv4.ip_forward=1
docker network connect --ip 10.99.0.20 pib_wan pib_nat_b
on nat_a 'sh /bench/net.sh --here init'
on nat_b 'sh /bench/net.sh --here init'

# The machines behind them. Both reach the fake Radius over TLS with the bench CA: Node through NODE_EXTRA_CA_CERTS,
# the agent (a `bench` build) through PI_ENV_BENCH_CA.
run client pib_lan_a 10.98.1.10 -e NODE_EXTRA_CA_CERTS=/bench/run/ca.pem
on client 'ip route replace default via 10.98.1.2'
run agent pib_lan_b 10.98.2.10 -e PI_ENV_BENCH_CA=/bench/run/ca.der
on agent 'ip route replace default via 10.98.2.2'

# admin <path>: a GET of the fake Radius admin API.
admin() {
	on relay "node -e 'fetch(\"http://127.0.0.1:8788$1\").then((r) => r.text()).then(console.log)'"
}
until admin /__bench/ready >/dev/null 2>&1; do sleep 0.2; done

# Enroll, configure the iroh endpoint, start the agent.
code=$(admin /__bench/code | sed 's/.*"code":"\([^"]*\)".*/\1/')
on agent "
	set -e
	pi-env enroll --gateway https://10.99.0.2:9443 --code $code --name bench --state /var/lib/pi-env >/dev/null
	printf '%s' '{\"relays\":[\"https://10.99.0.2:8443\"],\"relayCa\":\"/bench/run/ca.der\",\"bind\":\"0.0.0.0:7843\"}' \
		> /var/lib/pi-env/iroh.json
"
docker exec -d pib_agent sh -c 'pi-env agent --state /var/lib/pi-env > /bench/run/agent.log 2>&1'
tries=0
until admin /__bench/ready | grep -q '"ready":true' && on agent 'test -s /var/lib/pi-env/iroh-endpoint.json'; do
	tries=$((tries + 1))
	[ $tries -gt 150 ] && echo "up.sh: the agent did not connect; see bench/docker/run/agent.log" >&2 && exit 1
	sleep 0.2
done

# sshd on the agent, with a key for the client, whose known_hosts gets the agent's host key: plain `ssh -T` works.
on agent '
	set -e
	mkdir -p /bench/run/ssh /root/.ssh
	ssh-keygen -q -t ed25519 -N "" -f /bench/run/ssh/id_ed25519
	cp /bench/run/ssh/id_ed25519.pub /root/.ssh/authorized_keys
	chmod 700 /root/.ssh && chmod 600 /root/.ssh/authorized_keys
	ssh-keygen -A >/dev/null
	/usr/sbin/sshd
'
on client '
	mkdir -p /root/.ssh
	for try in $(seq 50); do
		ssh-keyscan -t ed25519 10.99.0.20 2>/dev/null | grep -v "^#" > /root/.ssh/known_hosts && test -s /root/.ssh/known_hosts && exit 0
		sleep 0.2
	done
	echo "up.sh: no ssh host key from the agent" >&2
	exit 1
'
# ssh refuses a private key others may read; the bind mount keeps the host's modes.
on client 'cp /bench/run/ssh/id_ed25519 /root/.ssh/bench && chmod 600 /root/.ssh/bench'

endpoint=$(on agent "node -p 'JSON.parse(require(\"fs\").readFileSync(\"/var/lib/pi-env/iroh-endpoint.json\")).endpointId'")
client_url=$(admin '/__bench/client-url?as=owner' | sed 's/.*"url":"\([^"]*\)".*/\1/')
cat > "$here/.env.json" <<EOF
{
  "clientUrl": "$client_url",
  "endpointId": "$endpoint",
  "relayUrl": "https://10.99.0.2:8443",
  "relayCa": "/bench/run/ca.der",
  "clientKey": "/bench/run/client.key",
  "sshTarget": "root@10.99.0.20",
  "sshKey": "/root/.ssh/bench"
}
EOF

# Allow the client's iroh key over the owner's Radius channel, as the owner's Pi would.
on client 'cd /pi/packages/env && node bench/docker/probe.ts allow' >&2
cat "$here/.env.json"
