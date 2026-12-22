// pi-env sessions over iroh (docs/iroh.md): an agent enrolled with the fake Radius, the owner allowing its client key
// through an env channel (`irohAllow`), then the conformance suite over `pi-env iroh-connect` in both stream mappings.
// Needs a daemon built with the `iroh` feature (`npm run test:iroh`); skipped otherwise. With the `bench` feature also
// the benchmarks' channel per request through Radius (bench/ws-streams-bridge.ts).

import { spawn, spawnSync } from "node:child_process";
import { createSocket } from "node:dgram";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { registerEnvConformance } from "@earendil-works/pi-durable/testing";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Connection } from "../src/connection.ts";
import { RemoteExecutionEnv } from "../src/remote-env.ts";
import { daemon } from "./daemon.ts";
import { FakeRelay } from "./fixtures/agent-relay.ts";

const scratch = mkdtempSync(join(tmpdir(), "pi-env-iroh-"));
const clientKey = join(scratch, "client.key");
const hasIroh = spawnSync(daemon, ["iroh-key", clientKey]).status === 0;
const bridge = join(import.meta.dirname, "fixtures/agent-bridge.ts");
const streamsBridge = join(import.meta.dirname, "../bench/ws-streams-bridge.ts");
const hasBench = (process.env.PI_ENV_DAEMON_FEATURES ?? "").split(",").includes("bench");
const cleanups: (() => void)[] = [() => rmSync(scratch, { recursive: true, force: true })];
afterAll(() => {
	for (const cleanup of cleanups.reverse()) cleanup();
});

/** Run the daemon without blocking the event loop (the fake relay answers from this process). */
function run(args: string[]): Promise<{ code: number; stdout: string; stderr: string }> {
	return new Promise((done) => {
		const child = spawn(daemon, args, { stdio: ["ignore", "pipe", "pipe"] });
		let stdout = "";
		let stderr = "";
		child.stdout.on("data", (chunk: Buffer) => {
			stdout += chunk.toString("utf8");
		});
		child.stderr.on("data", (chunk: Buffer) => {
			stderr += chunk.toString("utf8");
		});
		child.on("close", (code) => done({ code: code ?? -1, stdout, stderr }));
	});
}

/** A UDP port free right now on loopback. */
async function freeUdpPort(): Promise<number> {
	const socket = createSocket("udp4");
	await new Promise<void>((bound) => socket.bind(0, "127.0.0.1", bound));
	const { port } = socket.address();
	await new Promise<void>((closed) => socket.close(closed));
	return port;
}

let port = 0;
let endpointId = "";
let clientUrl = "";
const connections = new Map<string, Connection>();

/** The iroh connection of `mode`, made on first use. */
function iroh(mode: "streams" | "mux"): Connection {
	let connection = connections.get(mode);
	if (!connection) {
		connection = new Connection({
			command: [
				daemon,
				"iroh-connect",
				endpointId,
				"--addr",
				`127.0.0.1:${port}`,
				"--key",
				clientKey,
				"--mode",
				mode,
			],
		});
		connections.set(mode, connection);
		cleanups.push(() => connection?.close());
	}
	return connection;
}

describe.skipIf(!hasIroh)("pi-env over iroh", () => {
	beforeAll(async () => {
		const relay = await new FakeRelay().start();
		cleanups.push(() => relay.close());
		const state = join(scratch, "agent");
		const enroll = await run(["enroll", "--gateway", relay.url, "--code", relay.code(), "--state", state]);
		expect(enroll.code, enroll.stderr).toBe(0);
		port = await freeUdpPort();
		writeFileSync(join(state, "iroh.json"), JSON.stringify({ relays: [], bind: `127.0.0.1:${port}` }));
		const connected = relay.waitForHost();
		const agent = spawn(daemon, ["agent", "--state", state], { stdio: "ignore" });
		cleanups.push(() => agent.kill("SIGKILL"));
		await connected;
		// The owner allows this client's key over Radius, and learns the agent's endpoint.
		clientUrl = relay.clientUrl("owner");
		const radius = new Connection({ command: [process.execPath, bridge, clientUrl] });
		cleanups.push(() => radius.close());
		expect((await radius.info()).features).toContain("iroh");
		const clientId = spawnSync(daemon, ["iroh-key", clientKey]).stdout.toString().trim();
		const allowed = await radius.request("irohAllow", { endpointId: clientId });
		endpointId = allowed.json.endpointId as string;
		expect(endpointId).toMatch(/^[0-9a-f]{64}$/);
	}, 60_000);

	it("refuses an endpoint that is not allowed", async () => {
		const stranger = new Connection({
			command: [
				daemon,
				"iroh-connect",
				endpointId,
				"--addr",
				`127.0.0.1:${port}`,
				"--key",
				join(scratch, "stranger.key"),
			],
		});
		cleanups.push(() => stranger.close());
		await expect(stranger.info()).rejects.toThrow();
	}, 30_000);

	for (const mode of ["streams", "mux"] as const) {
		it(`says hello over ${mode}`, async () => {
			const info = await iroh(mode).info();
			expect(info.features).toContain("iroh");
		}, 30_000);

		registerEnvConformance(
			{ describe, expect, it },
			`RemoteExecutionEnv over iroh (${mode})`,
			async (use) => {
				const cwd = mkdtempSync(join(tmpdir(), "pi-env-iroh-conformance-"));
				try {
					await use(
						new RemoteExecutionEnv({
							connection: iroh(mode),
							id: `pi-env:iroh-${mode}`,
							cwd,
							watch: { pollIntervalMs: 100 },
						}),
					);
				} finally {
					rmSync(cwd, { recursive: true, force: true, maxRetries: 50, retryDelay: 100 });
				}
			},
			{ listFiles: true },
		);
	}

	describe.skipIf(!hasBench)("a channel per request through Radius (bench)", () => {
		let connection: Connection | undefined;
		const streams = () => {
			connection ??= new Connection({ command: [process.execPath, streamsBridge, clientUrl] });
			cleanups.push(() => connection?.close());
			return connection;
		};

		registerEnvConformance(
			{ describe, expect, it },
			"RemoteExecutionEnv over Radius, a channel per request",
			async (use) => {
				const cwd = mkdtempSync(join(tmpdir(), "pi-env-ws-streams-conformance-"));
				try {
					await use(
						new RemoteExecutionEnv({
							connection: streams(),
							id: "pi-env:ws-streams",
							cwd,
							watch: { pollIntervalMs: 100 },
						}),
					);
				} finally {
					rmSync(cwd, { recursive: true, force: true, maxRetries: 50, retryDelay: 100 });
				}
			},
			{ listFiles: true },
		);
	});
});
