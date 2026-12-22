// The benchmark report (docs/iroh.md "Benchmarks"): reads the raw runs bench/matrix.ts wrote to
// results/<date>/<profile>/<path>/<cell>/<workload>-<run>.json and writes results/<date>/REPORT.md, with the mean and
// a 95 % confidence interval (Student's t) of each headline metric per cell and profile. Lower or higher is better as
// each metric says; differences whose intervals overlap are marked as not distinguishable.
// Usage: node report.ts results/<date>

import { existsSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";

type Run = { profile: string; path: string; cell: string; workload: string; data: unknown };

/** A headline metric: where to find it in a run, its unit, and which way is better. */
type Metric = { name: string; workload: string; unit: string; better: "lower" | "higher"; pick: (data: unknown) => number };

/** The number at a dotted `path` in a run's JSON (a file this tool did not write: a trust boundary), else NaN. */
function at(data: unknown, path: string): number {
	let value = data;
	for (const key of path.split(".")) value = typeof value === "object" && value !== null ? (value as Record<string, unknown>)[key] : undefined;
	return typeof value === "number" ? value : Number.NaN;
}

const METRICS: Metric[] = [
	{ name: "Cold connect to hello (p50)", workload: "setup", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.coldHelloMs.p50") },
	{ name: "Idle lstat (p50)", workload: "idle", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.lstatMs.p50") },
	{ name: "Idle lstat (p99)", workload: "idle", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.lstatMs.p99") },
	{ name: "lstat under bulk load (p50)", workload: "hol", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.loadedLstatMs.p50") },
	{ name: "lstat under bulk load (p99)", workload: "hol", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.loadedLstatMs.p99") },
	{ name: "Terminal start under bulk load", workload: "hol", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.terminalReadyMs") },
	{ name: "Terminal echo under bulk load (p50)", workload: "hol", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.echoMs.p50") },
	{ name: "Terminal echo under bulk load (p99)", workload: "hol", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.echoMs.p99") },
	{ name: "Bulk read beside interactive load (counts whole 4 MiB reads: coarse below ~10 MiB/s)", workload: "hol", unit: "MiB/s", better: "higher", pick: (d) => at(d, "metrics.bulkMiBps") },
	{ name: "Download, one stream", workload: "throughput", unit: "MiB/s", better: "higher", pick: (d) => at(d, "metrics.downloadMiBps") },
	{ name: "Download, four parallel", workload: "throughput", unit: "MiB/s", better: "higher", pick: (d) => at(d, "metrics.parallel4MiBps") },
	{ name: "Upload", workload: "throughput", unit: "MiB/s", better: "higher", pick: (d) => at(d, "metrics.uploadMiBps") },
	{ name: "Outage after client IP change", workload: "recovery-rebind", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.outageMs") },
	{ name: "Outage after 10 s blackhole", workload: "recovery-blackhole", unit: "ms", better: "lower", pick: (d) => at(d, "metrics.outageMs") },
	{ name: "Client CPU per MiB (throughput)", workload: "throughput", unit: "ms/MiB", better: "lower", pick: (d) => (at(d, "client.cpuSeconds") * 1000) / payloadMiB(d) },
	{ name: "Agent CPU per MiB (throughput)", workload: "throughput", unit: "ms/MiB", better: "lower", pick: (d) => (at(d, "host.agentCpuSeconds") * 1000) / payloadMiB(d) },
	{ name: "Client peak RSS", workload: "throughput", unit: "MiB", better: "lower", pick: (d) => at(d, "client.peakRssKiB") / 1024 },
	{ name: "Agent container peak anonymous memory, under load", workload: "hol", unit: "MiB", better: "lower", pick: (d) => at(d, "host.agentPeakAnonKiB") / 1024 },
	{ name: "Wire bytes per payload byte", workload: "throughput", unit: "x", better: "lower", pick: (d) => at(d, "host.wireBytes") / (payloadMiB(d) * 2 ** 20) },
];

/** What a throughput run moves: one upload of its file, one download, then four in parallel. */
const payloadMiB = (data: unknown) => (at(data, "fileMiB") || 64) * 6;

/** t(0.975, n - 1) for small n. */
const T = [Number.NaN, 12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262];

function interval(values: number[]): { mean: number; half: number; n: number } {
	const n = values.length;
	const mean = values.reduce((a, b) => a + b, 0) / n;
	if (n < 2) return { mean, half: Number.NaN, n };
	const sd = Math.sqrt(values.reduce((sum, value) => sum + (value - mean) ** 2, 0) / (n - 1));
	return { mean, half: ((T[n - 1] ?? 1.96) * sd) / Math.sqrt(n), n };
}

function walk(dir: string): string[] {
	return readdirSync(dir).flatMap((name) => {
		const path = join(dir, name);
		return statSync(path).isDirectory() ? walk(path) : name.endsWith(".json") ? [path] : [];
	});
}

function load(root: string): Run[] {
	return walk(root).flatMap((file) => {
		const parts = relative(root, file).split("/");
		if (parts.length !== 4) return [];
		const [profile, path, cell, name] = parts as [string, string, string, string];
		const workload = name.replace(/-\d+\.json$/, "");
		return [{ profile, path, cell, workload, data: JSON.parse(readFileSync(file, "utf8")) as unknown }];
	});
}

const format = (value: number) => (Math.abs(value) >= 100 ? value.toFixed(0) : Math.abs(value) >= 10 ? value.toFixed(1) : value.toFixed(2));

function table(runs: Run[], profile: string, metric: Metric): string[] {
	const groups = new Map<string, number[]>();
	// Runs without a value: under load, that is the thing measured not happening within the run's window (a terminal
	// that never started, no echo, no lstat), so they are listed, not dropped.
	const missing = new Map<string, number>();
	for (const run of runs) {
		if (run.profile !== profile || run.workload !== metric.workload) continue;
		const value = metric.pick(run.data);
		const key = `${run.cell} (${run.path})`;
		if (!Number.isFinite(value)) {
			missing.set(key, (missing.get(key) ?? 0) + 1);
			continue;
		}
		groups.set(key, [...(groups.get(key) ?? []), value]);
	}
	const absent = [...missing].map(([key, count]) => `${key} ${count}/${count + (groups.get(key)?.length ?? 0)}`);
	const note = absent.length ? [`No value within the run's window: ${absent.join(", ")}.`, ""] : [];
	if (groups.size === 0) return absent.length ? [`**${metric.name}**`, "", ...note] : [];
	const rows = [...groups].map(([key, values]) => ({ key, ...interval(values) }));
	rows.sort((a, b) => (metric.better === "lower" ? a.mean - b.mean : b.mean - a.mean));
	const best = rows[0] as (typeof rows)[number];
	const lines = [`**${metric.name}** (${metric.unit}, ${metric.better} is better)`, "", "| cell (path) | mean | 95 % CI | n | vs best |", "|---|---:|---:|---:|---|"];
	for (const row of rows) {
		const overlaps = Math.abs(row.mean - best.mean) <= (row.half || 0) + (best.half || 0);
		const versus = row === best ? "best" : overlaps ? "not distinguishable" : `${format(row.mean / best.mean)}x`;
		lines.push(`| ${row.key} | ${format(row.mean)} | ±${Number.isNaN(row.half) ? "n/a" : format(row.half)} | ${row.n} | ${versus} |`);
	}
	return [...lines, "", ...note];
}

function main(): void {
	const root = process.argv[2] as string;
	const runs = load(root);
	const profiles = [...new Set(runs.map((run) => run.profile))].sort();
	const meta = existsSync(join(root, "meta.json"))
		? (JSON.parse(readFileSync(join(root, "meta.json"), "utf8")) as { binary?: Record<string, number> })
		: {};
	const out = ["# pi-env transports: benchmark report", "", `Raw data: this folder (${runs.length} runs). Generated by bench/report.ts.`, ""];
	if (meta.binary) {
		out.push("## Binary size", "", "| build | bytes |", "|---|---:|");
		for (const [build, bytes] of Object.entries(meta.binary)) out.push(`| ${build} | ${bytes} |`);
		out.push("");
	}
	for (const profile of profiles) {
		out.push(`## Profile: ${profile}`, "");
		for (const metric of METRICS) out.push(...table(runs, profile, metric));
	}
	writeFileSync(join(root, "REPORT.md"), out.join("\n"));
	console.log(`wrote ${join(root, "REPORT.md")}`);
}

main();
