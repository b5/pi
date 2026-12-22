// The benchmark matrix (docs/iroh.md "Benchmarks"), run on the host against the topology bench/docker/up.sh started:
// for each network profile, path, cell, workload and repetition, set the profile on both NATs, run bench/run.ts in the
// `client` container, and add what only the host sees: bytes on the client NAT's wire interface and the agent
// container's CPU time and peak memory (its cgroup: the agent, sshd and the ssh cell's `pi-env serve` alike).
// Usage (after bench/docker/up.sh): node matrix.ts [--resume results/<date>] [--runs 3] [--seconds 5] [--profiles lan,wan,wifi,cellular] [--cells ...] [--workloads ...]

import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { basename, join } from "node:path";

const NET = join(import.meta.dirname, "docker/net.sh");
const args = new Map<string, string>();
for (let index = 2; index < process.argv.length; index += 2) {
	args.set((process.argv[index] as string).replace(/^--/, ""), process.argv[index + 1] as string);
}
const list = (name: string, fallback: string) => (args.get(name) ?? fallback).split(",");
const runs = Number(args.get("runs") ?? 3);
const seconds = Number(args.get("seconds") ?? 5);
/** The bulk file per profile: about the same transfer time at each profile's rate. */
const FILE_MIB: Record<string, number> = { lan: 64, wan: 32, wifi: 16, cellular: 8 };
// The throughput workload moves six times its file. On the lossy profiles loss, not the rate, bounds a TCP flow
// (Mathis: about 0.6 MB/s on wifi, 0.2 MB/s on cellular), so a smaller file keeps one run near a minute.
const THROUGHPUT_MIB: Record<string, number> = { lan: 64, wan: 32, wifi: 4, cellular: 2 };
const profiles = list("profiles", "lan,wan,wifi,cellular");
const cells = list("cells", "ssh,ws-mux,ws-streams,quic-mux,quic-streams");
const workloads = list("workloads", "setup,idle,hol,throughput,recovery-rebind,recovery-blackhole");
const resume = args.get("resume");
const date = resume ? basename(resume) : new Date().toISOString().slice(0, 16).replace(/[:T]/g, "-");
const results = join(import.meta.dirname, "results", date);
/** Where the client container sees `results` (the repository is mounted at /pi). */
const inContainer = `/pi/packages/env/bench/results/${date}`;

/** Run `command` in the topology's container `name` (bench/docker/up.sh: client, agent, relay, nat_a, nat_b). */
function exec(name: string, ...command: string[]): string {
	return execFileSync("docker", ["exec", `pib_${name}`, ...command], { encoding: "utf8" });
}

/** Change the network (bench/docker/net.sh, which runs on the host and reaches the routers itself). */
function net(...command: string[]): string {
	return execFileSync("sh", [NET, ...command], { encoding: "utf8" });
}

/** Bytes through the client NAT's wan interface (both directions). */
function wireBytes(): number {
	return Number(net("bytes").trim());
}

/** The agent container's CPU time (s) from its cgroup. */
function agentCpu(): number {
	const usage = /usage_usec (\d+)/.exec(exec("agent", "cat", "/sys/fs/cgroup/cpu.stat"))?.[1];
	return Number(usage) / 1e6;
}

/** The agent container's anonymous memory (KiB) from its cgroup: not memory.current, which counts the page cache of
 * the files the workloads move. */
function agentMemory(): number {
	const anon = /^anon (\d+)$/m.exec(exec("agent", "cat", "/sys/fs/cgroup/memory.stat"))?.[1];
	return Number(anon) / 1024;
}

/** Paths a cell runs on: iroh direct (hole punched) and relayed; the TCP cells have one. */
function paths(cell: string): string[] {
	return cell.startsWith("quic") ? ["direct", "relayed"] : ["tcp"];
}

async function once(profile: string, path: string, cell: string, workload: string, run: number): Promise<void> {
	const dir = join(results, profile, path, cell);
	mkdirSync(dir, { recursive: true });
	const file = `${workload}-${run}.json`;
	if (resume && existsSync(join(dir, file))) return;
	const recovery = workload.startsWith("recovery");
	const duration = workload === "recovery-blackhole" ? 25 : recovery ? 12 : seconds;
	const wireBefore = wireBytes();
	const cpuBefore = agentCpu();
	let peakKiB = agentMemory();
	const sampler = setInterval(() => {
		try {
			peakKiB = Math.max(peakKiB, agentMemory());
		} catch {}
	}, 500);
	const child = spawn(
		"docker",
		["exec", "pib_client", "node", "/pi/packages/env/bench/run.ts", "--cell", cell, "--workload", recovery ? "recovery" : workload, "--env", "/bench/.env.json", "--out", `${inContainer}/${profile}/${path}/${cell}/${file}`, "--seconds", String(duration), "--mib", String((workload === "throughput" ? THROUGHPUT_MIB : FILE_MIB)[profile] ?? 16)],
		{ stdio: ["ignore", "inherit", "inherit"] },
	);
	// Listen at once: a run that fails fast would otherwise close before the disturbance below, unheard.
	const closed = new Promise<number>((done) => child.on("close", (status) => done(status ?? -1)));
	if (recovery) {
		await new Promise((resume) => setTimeout(resume, 4000));
		if (workload === "recovery-rebind") net("rebind");
		else net("blackhole", "10");
	}
	const code = await closed;
	clearInterval(sampler);
	if (code !== 0) {
		console.error(`  failed: ${profile}/${path}/${cell}/${file} (exit ${code})`);
		return;
	}
	const out = join(dir, file);
	const data = JSON.parse(readFileSync(out, "utf8")) as Record<string, unknown>;
	data.host = { wireBytes: wireBytes() - wireBefore, agentCpuSeconds: agentCpu() - cpuBefore, agentPeakAnonKiB: peakKiB };
	writeFileSync(out, JSON.stringify(data));
}

async function main(): Promise<void> {
	mkdirSync(results, { recursive: true });
	if (!resume) writeFileSync(join(results, "meta.json"), JSON.stringify({ runs, seconds, profiles, cells, workloads, started: new Date().toISOString(), binary: binarySizes() }));
	const total = profiles.length * cells.reduce((sum, cell) => sum + paths(cell).length, 0) * workloads.length * runs;
	let done = 0;
	for (const profile of profiles) {
		net("profile", profile);
		for (const cell of cells) {
			for (const path of paths(cell)) {
				net("relayed", path === "relayed" ? "on" : "off");
				for (const workload of workloads) {
					for (let run = 1; run <= runs; run++) {
						done++;
						console.log(`[${done}/${total}] ${profile} ${path} ${cell} ${workload} #${run}`);
						await once(profile, path, cell, workload, run);
					}
				}
			}
		}
	}
	net("relayed", "off");
	net("profile", "none");
	console.log(`results in ${results}; report: node bench/report.ts ${results}`);
}

/** Release binary sizes with and without the transport (from bench/docker/up.sh's builds, when present). */
function binarySizes(): Record<string, number> | undefined {
	try {
		return JSON.parse(readFileSync(join(import.meta.dirname, "docker/.binary-sizes.json"), "utf8")) as Record<string, number>;
	} catch {
		return undefined;
	}
}

await main();
