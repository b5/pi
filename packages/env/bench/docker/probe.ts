// A one-shot client of the topology (up.sh), run in the `client` container by smoke.sh: opens one connection of the
// named transport, says hello, and prints what it saw as JSON.
//
//   node probe.ts allow                              allow the client key over Radius (`irohAllow`)
//   node probe.ts radius                             hello through the fake Radius (WebSocket, multiplexed)
//   node probe.ts iroh <streams|mux>                 hello over iroh, the relay as the only address hint
//   node probe.ts ssh                                hello over ssh
//   node probe.ts path <streams|mux> <ms>            run the bridge itself for <ms>, end its stdin, print its --stats
//                                                    (as Connection.close would, with SIGTERM, which it handles too)

import { execFileSync, spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { Connection } from "../../src/connection.ts";

type Env = {
	clientUrl: string;
	endpointId: string;
	relayUrl: string;
	relayCa: string;
	clientKey: string;
	sshTarget: string;
	sshKey: string;
};
const env = JSON.parse(readFileSync("/bench/.env.json", "utf8")) as Env;
const bridge = "/pi/packages/env/test/fixtures/agent-bridge.ts";
const [kind, ...args] = process.argv.slice(2);

function command(): string[] {
	switch (kind) {
		case "allow":
		case "radius":
			return [process.execPath, bridge, env.clientUrl];
		case "iroh": {
			const [mode = "streams"] = args;
			return [
				"pi-env",
				"iroh-connect",
				env.endpointId,
				"--relay",
				env.relayUrl,
				"--relay-ca",
				env.relayCa,
				"--mode",
				mode,
				"--key",
				env.clientKey,
			];
		}
		case "ssh":
			// As the runner's ssh cell runs it: known_hosts holds the agent's key (up.sh).
			return ["ssh", "-T", "-i", env.sshKey, env.sshTarget, "pi-env"];
		default:
			throw new Error(`unknown probe ${kind}`);
	}
}

if (kind === "path") {
	const [mode = "streams", ms = "3000"] = args;
	const stats = `/tmp/path-${process.pid}.json`;
	const bridge = spawn("pi-env", [
		"iroh-connect",
		env.endpointId,
		"--relay",
		env.relayUrl,
		"--relay-ca",
		env.relayCa,
		"--mode",
		mode,
		"--key",
		env.clientKey,
		"--stats",
		stats,
		"serve",
		"--token",
		"ab",
	]);
	bridge.stdout.resume();
	const json = Buffer.from(JSON.stringify({ op: "hello", protocol: 1 }));
	const frame = Buffer.alloc(13);
	frame.writeUInt32BE(9 + json.length, 0);
	frame.writeUInt8(1, 4);
	frame.writeUInt32BE(1, 5);
	frame.writeUInt32BE(json.length, 9);
	bridge.stdin.write(Buffer.concat([frame, json]));
	await new Promise((resume) => setTimeout(resume, Number(ms)));
	bridge.stdin.end();
	await new Promise((exited) => bridge.once("exit", exited));
	console.log(readFileSync(stats, "utf8"));
	process.exit(0);
}

const started = performance.now();
const connection = new Connection({ command: command() });
try {
	if (kind === "allow") {
		const endpointId = execFileSync("pi-env", ["iroh-key", env.clientKey]).toString().trim();
		const reply = await connection.request("irohAllow", { endpointId });
		console.log(JSON.stringify({ allowed: endpointId, agent: reply.json }));
	} else {
		const info = await connection.info();
		const helloMs = performance.now() - started;
		const pinged = performance.now();
		await connection.request("lstat", { path: "/" });
		console.log(
			JSON.stringify({ kind, args, helloMs, lstatMs: performance.now() - pinged, features: info.features.length }),
		);
	}
} finally {
	await connection.close();
}
