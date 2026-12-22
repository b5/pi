// The benchmarks' Radius: the agent tests' fake relay (test/fixtures/agent-relay.ts), on all interfaces of the
// `relay` container, with a small admin API for the scripts that set the topology up.
//
// It serves over TLS, as production Radius does, with the topology's certificate for the relay (docker/up.sh): the
// agent trusts the bench CA through `PI_ENV_BENCH_CA` (a `bench` build only), Node clients through
// `NODE_EXTRA_CA_CERTS`.
//
//   node bench/relay-server.ts [--port 9443] [--admin 8788] [--public 10.99.0.2] [--cert relay.pem] [--key relay.key]
//
//   GET /__bench/code                 a fresh enrollment code
//   GET /__bench/client-url?as=owner  the URL of a client channel to the enrolled machine, from outside this host
//   GET /__bench/ready                {"ready": true} while the machine's host socket is connected

import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { createServer as createTlsServer } from "node:https";
import { FakeRelay } from "../test/fixtures/agent-relay.ts";

function option(name: string, fallback: string): string {
	const index = process.argv.indexOf(`--${name}`);
	return index > 0 ? (process.argv[index + 1] ?? fallback) : fallback;
}

const port = Number(option("port", "9443"));
const admin = Number(option("admin", "8788"));
const publicHost = option("public", "10.99.0.2");

const relay = new FakeRelay();
// Instead of `start()`, which listens on loopback over plain http: a TLS server handing its requests and upgrades to
// the fixture's handlers.
const tls = createTlsServer({
	cert: readFileSync(option("cert", "/bench/run/relay.pem")),
	key: readFileSync(option("key", "/bench/run/relay.key")),
});
tls.on("request", (request, response) => relay.server.emit("request", request, response));
tls.on("upgrade", (request, socket, head) => {
	// The fixture throws when a client channel comes while no host is connected (a host that is reconnecting, say);
	// Radius refuses that channel, and so does this, instead of dying with every later run.
	try {
		relay.server.emit("upgrade", request, socket, head);
	} catch (error) {
		console.error(`refused a channel: ${error instanceof Error ? error.message : String(error)}`);
		socket.end("HTTP/1.1 503 Service Unavailable\r\nconnection: close\r\n\r\n");
	}
});
await new Promise<void>((listening) => tls.listen(port, "0.0.0.0", listening));
relay.url = `https://${publicHost}:${port}`;

createServer((request, response) => {
	const url = new URL(request.url ?? "/", "http://admin");
	const answer = (status: number, value: unknown) => {
		response.writeHead(status, { "content-type": "application/json" });
		response.end(JSON.stringify(value));
	};
	switch (url.pathname) {
		case "/__bench/code":
			return answer(200, { code: relay.code() });
		case "/__bench/client-url": {
			if (!relay.serverId) return answer(409, { error: "no machine enrolled" });
			const as = url.searchParams.get("as") === "member" ? "member" : "owner";
			return answer(200, { url: `wss://${publicHost}:${port}/v1/servers/${relay.serverId}/connect?as=${as}` });
		}
		case "/__bench/ready":
			return answer(200, { ready: relay.host !== undefined, serverId: relay.serverId ?? null });
		default:
			return answer(404, { error: "unknown" });
	}
}).listen(admin, "0.0.0.0");

console.log(`fake radius on https://0.0.0.0:${port}, admin on 0.0.0.0:${admin}`);
