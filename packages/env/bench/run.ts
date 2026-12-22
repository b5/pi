// One benchmark run (docs/iroh.md "Benchmarks"): one cell (transport x stream mapping) and one workload, through the
// same `Connection` Pi uses, so every cell pays the same client costs. Runs inside the `client` container; the
// orchestrator (bench/matrix.ts) sets the network profile and collects host-side counters around it.
// Usage: node run.ts --cell <cell> --workload <workload> --env <.env.json> --out <file.json> [--seconds N] [--mib N]

import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { Connection, type Json } from "../src/connection.ts";

type Cell = "ssh" | "ws-mux" | "ws-streams" | "quic-mux" | "quic-streams";
type Workload = "setup" | "idle" | "hol" | "throughput" | "recovery";

/** What bench/docker/up.sh writes for runners. */
type BenchEnv = {
	clientUrl: string;
	endpointId: string;
	relayUrl: string;
	relayCa: string;
	clientKey: string;
	sshTarget: string;
	sshKey: string;
};

const args = new Map<string, string>();
for (let index = 2; index < process.argv.length; index += 2) {
	args.set((process.argv[index] as string).replace(/^--/, ""), process.argv[index + 1] as string);
}
const cell = args.get("cell") as Cell;
const workload = args.get("workload") as Workload;
const env = JSON.parse(readFileSync(args.get("env") as string, "utf8")) as BenchEnv;
const seconds = Number(args.get("seconds") ?? 10);
const statsFile = `/tmp/iroh-stats-${process.pid}.json`;
const PI_ENV = process.env.PI_ENV_BIN ?? "pi-env";
const BRIDGE = join(import.meta.dirname, "../test/fixtures/agent-bridge.ts");
const STREAMS_BRIDGE = join(import.meta.dirname, "ws-streams-bridge.ts");
const CHUNK_MAX = 4 * 1024 * 1024;
/** The bulk file: smaller on slow profiles, so a run takes seconds, not minutes (matrix.ts picks it). */
const FILE_MIB = Number(args.get("mib") ?? 64);

/** How long a run may take before the watchdog ends it: the timed phases, plus moving its file six times at 100 KiB/s. */
function watchdogSeconds(): number {
	return seconds * 4 + 120 + (workload === "throughput" ? (FILE_MIB * 6 * 1024) / 100 : 0);
}
const FILE_BYTES = FILE_MIB * 1024 * 1024;
/** Requests move at most 4 MiB, and never more than the file: a smaller file is then exactly what moves. */
const CHUNK = Math.min(CHUNK_MAX, FILE_BYTES);

function command(): string[] {
	switch (cell) {
		case "ssh":
			return ["ssh", "-T", "-i", env.sshKey, "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR", env.sshTarget, PI_ENV];
		case "ws-mux":
			return [process.execPath, BRIDGE, env.clientUrl];
		case "ws-streams":
			return [process.execPath, STREAMS_BRIDGE, env.clientUrl];
		case "quic-mux":
		case "quic-streams":
			return [PI_ENV, "iroh-connect", env.endpointId, "--relay", env.relayUrl, "--relay-ca", env.relayCa, "--key", env.clientKey, "--mode", cell === "quic-mux" ? "mux" : "streams", "--stats", statsFile];
	}
}

const connect = () => new Connection({ command: command() });
/** Progress on stderr, so a stalled run shows where it stalled. */
const phase = (what: string) => process.stderr.write(`  ${cell}/${workload}: ${what}\n`);
/** How long one echo may take before it counts as lost. */
const ECHO_TIMEOUT_MS = 5000;
const now = () => performance.now();

/** Percentiles of `samples` (ms), nearest rank. */
function summary(samples: number[]): Json {
	const sorted = [...samples].sort((a, b) => a - b);
	const at = (p: number) => sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)] ?? null;
	return { n: sorted.length, p50: at(50), p90: at(90), p99: at(99), p999: at(99.9), max: sorted.at(-1) ?? null };
}

/** The bridge or ssh process the connection started: the runner's child that is not itself. */
function childPids(): number[] {
	return readdirSync("/proc")
		.filter((name) => /^\d+$/.test(name))
		.filter((pid) => {
			try {
				return readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]?.split(" ")[1] === String(process.pid);
			} catch {
				return false;
			}
		})
		.map(Number);
}

/** CPU seconds and peak RSS (KiB) of `pid`, from /proc; zero once it is gone (a reconnect started another). */
function usage(pid: number): { cpuSeconds: number; peakRssKiB: number } {
	try {
		return readUsage(pid);
	} catch {
		return { cpuSeconds: 0, peakRssKiB: 0 };
	}
}

function readUsage(pid: number): { cpuSeconds: number; peakRssKiB: number } {
	const stat = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]?.split(" ") ?? [];
	const ticks = Number(stat[11]) + Number(stat[12]);
	const hwm = /VmHWM:\s+(\d+)/.exec(readFileSync(`/proc/${pid}/status`, "utf8"))?.[1];
	return { cpuSeconds: ticks / 100, peakRssKiB: Number(hwm ?? 0) };
}

async function lstat(connection: Connection): Promise<number> {
	const start = now();
	await connection.request("lstat", { path: "/tmp" });
	return now() - start;
}

/** A 64 MiB file on the agent, written in 4 MiB chunks; the write rate is the upload throughput. */
async function writeFile(connection: Connection, path: string): Promise<number> {
	const start = now();
	const first = await connection.request("write", { path, append: false, keep: true }, { payload: randomChunk() });
	const handle = first.json.handle as number;
	for (let written = CHUNK; written < FILE_BYTES; written += CHUNK) {
		await connection.request("writeChunk", { handle }, { payload: randomChunk() });
	}
	await connection.request("close", { handle });
	return FILE_BYTES / 2 ** 20 / ((now() - start) / 1000);
}

let random: Uint8Array | undefined;
/** 4 MiB of random bytes, made once: no transport here compresses, but nothing should be able to. */
function randomChunk(): Uint8Array {
	if (!random) {
		random = new Uint8Array(CHUNK);
		for (let offset = 0; offset < CHUNK; offset += 65536) crypto.getRandomValues(random.subarray(offset, offset + 65536));
	}
	return random;
}

/** Read the file once in 4 MiB chunks, or until `stop`; returns the bytes read. */
async function readPass(connection: Connection, handle: number, stop: () => boolean): Promise<number> {
	let bytes = 0;
	for (let offset = 0; offset < FILE_BYTES && !stop(); offset += CHUNK) {
		bytes += (await connection.request("pread", { handle, offset, length: CHUNK })).payload.length;
	}
	return bytes;
}

/** Read the file over and over until `stop`, or once when `stop` is absent; returns MiB read. */
async function readFileLoop(connection: Connection, path: string, stop?: () => boolean): Promise<number> {
	const handle = (await connection.request("open", { path, noFollow: false })).json.handle as number;
	let bytes = 0;
	do bytes += await readPass(connection, handle, stop ?? (() => false));
	while (stop && !stop());
	await connection.request("close", { handle });
	return bytes / 2 ** 20;
}

let echoTimeouts = 0;
let echoError: string | undefined;
let terminalReadyMs: number | undefined;

/** A terminal running `cat`: write one byte, time until the terminal echoes it. */
async function echoProbe(connection: Connection, stop: () => boolean): Promise<number[]> {
	let target = 0;
	let waiting: { byte: number; start: number; done: (ms: number) => void } | undefined;
	// Ended by cancelling: a ^D after bytes without a newline only flushes the line, and `cat` would never exit.
	const end = new AbortController();
	const terminal = connection
		.request(
			"pty",
			{ argv: ["cat"], cwd: "/tmp", env: { TERM: "dumb" }, inheritEnv: true, cols: 80, rows: 24 },
			{
				signal: end.signal,
				onStart: (id) => {
					target = id;
				},
				onEvent: (json, payload) => {
					if (json.kind === "output" && waiting && payload.includes(waiting.byte)) {
						const { start, done } = waiting;
						waiting = undefined;
						done(now() - start);
					}
				},
			},
		)
		.then(
			(reply) => phase(`terminal ended: ${JSON.stringify(reply.json)}`),
			(error: Error) => phase(end.signal.aborted ? "terminal ended" : `terminal failed: ${error.message}`),
		);
	// `onStart` fires as the request is queued, before the agent has it: until the terminal accepts a write (a byte
	// outside the probe's a-z), keystrokes would race its start. How long that takes is itself a measurement.
	const started = now();
	for (;;) {
		if (stop()) break;
		if (target !== 0) {
			try {
				await connection.request("ptyWrite", { target }, { payload: new Uint8Array([48]) });
				terminalReadyMs = now() - started;
				break;
			} catch {
				// Not running yet.
			}
		}
		await new Promise((resume) => setTimeout(resume, 20));
	}
	const samples: number[] = [];
	for (let index = 0; terminalReadyMs !== undefined && !stop(); index++) {
		const byte = 97 + (index % 26);
		const sample = new Promise<number>((done) => {
			waiting = { byte, start: now(), done };
			setTimeout(() => done(Number.POSITIVE_INFINITY), ECHO_TIMEOUT_MS);
		});
		try {
			await connection.request("ptyWrite", { target }, { payload: new Uint8Array([byte]) });
		} catch (error) {
			// The terminal is gone: recorded, not fatal, so the run still reports the rest.
			echoError = error instanceof Error ? error.message : String(error);
			waiting = undefined;
			break;
		}
		const ms = await sample;
		waiting = undefined;
		if (Number.isFinite(ms)) samples.push(ms);
		else echoTimeouts++;
		await new Promise((resume) => setTimeout(resume, 50));
	}
	end.abort();
	await terminal;
	return samples;
}

async function setup(): Promise<Json> {
	const cold: number[] = [];
	const firstRequest: number[] = [];
	for (let run = 0; run < 10; run++) {
		const start = now();
		const connection = connect();
		await connection.info();
		cold.push(now() - start);
		firstRequest.push(await lstat(connection));
		await connection.close();
	}
	return { coldHelloMs: summary(cold), firstRequestMs: summary(firstRequest) };
}

async function idle(connection: Connection): Promise<Json> {
	const samples: number[] = [];
	for (let index = 0; index < 100; index++) samples.push(await lstat(connection));
	return { lstatMs: summary(samples), samples };
}

/** Head-of-line blocking: small requests and terminal echo while two bulk reads fill the link. */
async function hol(connection: Connection): Promise<Json> {
	const path = `/tmp/pi-bench-${cell}.bin`;
	phase("writing the file");
	await writeFile(connection, path);
	phase("idle samples");
	const quiet = await idle(connection);
	phase("loaded");
	const end = now() + seconds * 1000;
	const stop = () => now() > end;
	const bulk = Promise.all([readFileLoop(connection, path, stop), readFileLoop(connection, path, stop)]);
	await new Promise((resume) => setTimeout(resume, 500));
	const lstats: number[] = [];
	const smalls = (async () => {
		while (!stop()) {
			lstats.push(await lstat(connection));
			await new Promise((resume) => setTimeout(resume, 20));
		}
	})();
	const echoes = echoProbe(connection, stop);
	const [mib] = await Promise.all([bulk, smalls]);
	phase("bulk and lstat done");
	const echo = await echoes;
	phase("echo done");
	return {
		idleLstatMs: quiet.lstatMs,
		loadedLstatMs: summary(lstats),
		echoMs: summary(echo),
		echoTimeouts,
		echoError,
		terminalReadyMs,
		bulkMiBps: mib.reduce((a, b) => a + b, 0) / seconds,
		samples: { lstat: lstats, echo },
	};
}

async function throughput(connection: Connection): Promise<Json> {
	const path = `/tmp/pi-bench-${cell}.bin`;
	const uploadMiBps = await writeFile(connection, path);
	const single = now();
	const downloadMiBps = (await readFileLoop(connection, path)) / ((now() - single) / 1000);
	const parallel = now();
	const read = await Promise.all([0, 1, 2, 3].map(() => readFileLoop(connection, path)));
	const parallel4MiBps = read.reduce((a, b) => a + b, 0) / ((now() - parallel) / 1000);
	return { uploadMiBps, downloadMiBps, parallel4MiBps };
}

/** Outage: lstat every 50 ms for `seconds`; the orchestrator disturbs the network meanwhile. Reports the longest gap. */
async function recovery(connection: Connection): Promise<Json> {
	const end = now() + seconds * 1000;
	const successes: number[] = [];
	let failures = 0;
	const sessions = new Set<number>();
	while (now() < end) {
		const abort = AbortSignal.timeout(2000);
		try {
			const reply = await connection.request("lstat", { path: "/tmp" }, { signal: abort });
			sessions.add(reply.session);
			successes.push(now());
		} catch {
			failures++;
		}
		await new Promise((resume) => setTimeout(resume, 50));
	}
	let gap = 0;
	for (let index = 1; index < successes.length; index++) {
		gap = Math.max(gap, (successes[index] as number) - (successes[index - 1] as number));
	}
	return { outageMs: gap, failures, sessions: sessions.size, successes: successes.length };
}

async function main(): Promise<void> {
	const started = new Date().toISOString();
	// A run that stalls (a lost reply the transport never delivers) must not hold up the matrix: it fails, visibly.
	setTimeout(() => {
		phase("watchdog: stalled, giving up");
		process.exit(3);
	}, watchdogSeconds() * 1000).unref();
	let metrics: Json;
	let client: Json | undefined;
	if (workload === "setup") {
		metrics = await setup();
	} else {
		const connection = connect();
		await connection.info();
		const pids = childPids();
		const before = pids.map(usage);
		metrics = await { idle, hol, throughput, recovery }[workload](connection);
		const after = pids.map(usage);
		client = {
			cpuSeconds: after.reduce((sum, value, index) => sum + value.cpuSeconds - (before[index]?.cpuSeconds ?? 0), 0),
			peakRssKiB: after.reduce((sum, value) => sum + value.peakRssKiB, 0),
		};
		await connection.close();
	}
	let iroh: Json | undefined;
	try {
		iroh = JSON.parse(readFileSync(statsFile, "utf8")) as Json;
	} catch {}
	writeFileSync(args.get("out") as string, JSON.stringify({ cell, workload, seconds, fileMiB: FILE_MIB, started, metrics, client, iroh }));
}

await main();
