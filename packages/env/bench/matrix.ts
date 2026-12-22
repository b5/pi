// The benchmark matrix (docs/iroh.md "Benchmarks"), run on the host against the topology bench/docker/up.sh started:
// for each network profile, path, cell, workload and repetition, set the profile on both NATs, run bench/run.ts in the
// `client` container, and add what only the host sees: bytes on the client NAT's wire interface and the agent
// container's CPU time and peak memory (its cgroup: the agent, sshd and the ssh cell's `pi-env serve` alike).
// Usage: node matrix.ts [--runs 5] [--seconds 10] [--profiles lan,wan,wifi,cellular] [--cells ...] [--workloads ...]

import { execFileSync, spawn } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const COMPOSE = join(import.meta.dirname, "docker/compose.yml");
const args = new Map<string, string>();
for (let index = 2; index < process.argv.length; index += 2) {
	args.set((process.argv[index] as string).replace(/^--/, ""), process.argv[index + 1] as string);
}
const list = (name: string, fallback: string) => (args.get(name) ?? fallback).split(",");
const runs = Number(args.get("runs") ?? 5);
const seconds = Number(args.get("seconds") ?? 10);
const profiles = list("profiles", "lan,wan,wifi,cellular");
const cells = list("cells", "ssh,ws-mux,ws-streams,quic-mux,quic-streams");
const workloads = list("workloads", "setup,idle,hol,throughput,recovery-rebind,recovery-blackhole");
const date = new Date().toISOString().slice(0, 16).replace(/[:T]/g, "-");
const results = join(import.meta.dirname, "results", date);
/** Where the client container sees `results` (the repository is mounted at /pi). */
const inContainer = `/pi/packages/env/bench/results/${date}`;

function compose(...command: string[]): string {
	return execFileSync("docker", ["compose", "-f", COMPOSE, "exec", "-T", ...command], { encoding: "utf8" });
}

/** Bytes through the client NAT's wan interface (both directions). */
function wireBytes(): number {
	return Number(compose("nat_a", "/bench/net.sh", "bytes").trim());
}

/** The agent container's CPU time (s) from its cgroup. */
function agentCpu(): number {
	const usage = /usage_usec (\d+)/.exec(compose("agent", "cat", "/sys/fs/cgroup/cpu.stat"))?.[1];
	return Number(usage) / 1e6;
}

function agentMemory(): number {
	return Number(compose("agent", "cat", "/sys/fs/cgroup/memory.current").trim()) / 1024;
}

/** Paths a cell runs on: iroh direct (hole punched) and relayed; the TCP cells have one. */
function paths(cell: string): string[] {
	return cell.startsWith("quic") ? ["direct", "relayed"] : ["tcp"];
}

async function once(profile: string, path: string, cell: string, workload: string, run: number): Promise<void> {
	const dir = join(results, profile, path, cell);
	mkdirSync(dir, { recursive: true });
	const file = `${workload}-${run}.json`;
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
		["compose", "-f", COMPOSE, "exec", "-T", "client", "node", "/pi/packages/env/bench/run.ts", "--cell", cell, "--workload", recovery ? "recovery" : workload, "--env", "/bench/.env.json", "--out", `${inContainer}/${profile}/${path}/${cell}/${file}`, "--seconds", String(duration)],
		{ stdio: ["ignore", "inherit", "inherit"] },
	);
	if (recovery) {
		await new Promise((resume) => setTimeout(resume, 4000));
		if (workload === "recovery-rebind") compose("nat_a", "/bench/net.sh", "rebind");
		else compose("nat_a", "/bench/net.sh", "blackhole", "10");
	}
	const code = await new Promise<number>((done) => child.on("close", (status) => done(status ?? -1)));
	clearInterval(sampler);
	if (code !== 0) {
		console.error(`  failed: ${profile}/${path}/${cell}/${file} (exit ${code})`);
		return;
	}
	const out = join(dir, file);
	const data = JSON.parse(readFileSync(out, "utf8")) as Record<string, unknown>;
	data.host = { wireBytes: wireBytes() - wireBefore, agentCpuSeconds: agentCpu() - cpuBefore, agentPeakRssKiB: peakKiB };
	writeFileSync(out, JSON.stringify(data));
}

async function main(): Promise<void> {
	mkdirSync(results, { recursive: true });
	writeFileSync(join(results, "meta.json"), JSON.stringify({ runs, seconds, profiles, cells, workloads, started: new Date().toISOString(), binary: binarySizes() }));
	const total = profiles.length * cells.reduce((sum, cell) => sum + paths(cell).length, 0) * workloads.length * runs;
	let done = 0;
	for (const profile of profiles) {
		for (const nat of ["nat_a", "nat_b"]) compose(nat, "/bench/net.sh", "profile", profile);
		for (const cell of cells) {
			for (const path of paths(cell)) {
				compose("nat_a", "/bench/net.sh", "relayed", path === "relayed" ? "on" : "off");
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
	compose("nat_a", "/bench/net.sh", "relayed", "off");
	for (const nat of ["nat_a", "nat_b"]) compose(nat, "/bench/net.sh", "profile", "none");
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
