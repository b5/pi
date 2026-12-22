// Benchmarks only (docs/iroh.md "Benchmarks"): a pi-env session through Radius with a WebSocket channel per request, as
// a daemon command for `Connection`: `node ws-streams-bridge.ts <client-url> serve --token <hex>`. The control channel
// carries hello, pings and the in-order operations; every other request takes a channel from a pool of request
// channels (daemon/src/agent/bench_streams.rs), which goes back to the pool once its request finished. The pool starts
// warm, so the cell measures a channel per request, not the cost of opening channels.

const url = process.argv[2] as string;
const token = process.argv[process.argv.indexOf("--token") + 1] as string;
const WARM = Number(process.env.PI_ENV_BENCH_POOL ?? 8);
const REQUEST = 1;
const RESULT = 2;
const ERROR = 3;
const CANCEL = 5;
/** As `CONTROL_OPS` in daemon/src/iroh/mod.rs. */
const CONTROL_OPS = new Set([
	"hello",
	"ptyWrite",
	"ptyResize",
	"ptyForeground",
	"processWrite",
	"processCloseStdin",
	"forwards",
	"forwardSet",
	"forwardRemove",
	"irohAllow",
]);

/** Splits a byte stream into whole frames (`u32 length | u8 type | u32 id | u32 jsonLength | json | payload`). */
class Framer {
	#buffer: Buffer = Buffer.alloc(0);
	readonly #onFrame: (frame: Buffer) => void;

	constructor(onFrame: (frame: Buffer) => void) {
		this.#onFrame = onFrame;
	}

	push(chunk: Buffer): void {
		this.#buffer = this.#buffer.length ? Buffer.concat([this.#buffer, chunk]) : chunk;
		while (this.#buffer.length >= 4) {
			const length = 4 + this.#buffer.readUInt32BE(0);
			if (this.#buffer.length < length) return;
			this.#onFrame(this.#buffer.subarray(0, length));
			this.#buffer = this.#buffer.subarray(length);
		}
	}
}

const kind = (frame: Buffer) => frame[4] as number;
const idOf = (frame: Buffer) => frame.readUInt32BE(5);
function opOf(frame: Buffer): string | undefined {
	const jsonLength = frame.readUInt32BE(9);
	try {
		return (JSON.parse(frame.subarray(13, 13 + jsonLength).toString("utf8")) as { op?: string }).op;
	} catch {
		return undefined;
	}
}

type RequestChannel = { socket: WebSocket; open: Promise<void> };
const idle: RequestChannel[] = [];
const busy = new Map<number, RequestChannel>();
let session: string | undefined;
let sessionKnown: () => void = () => {};
const sessionReady = new Promise<void>((resolve) => {
	sessionKnown = resolve;
});
let pending = Promise.resolve();

function openRequestChannel(): RequestChannel {
	const socket = new WebSocket(url, "pi-server.client.v2");
	socket.binaryType = "arraybuffer";
	const channel: RequestChannel = {
		socket,
		open: new Promise((opened, failed) => {
			socket.addEventListener("open", () => {
				socket.send(JSON.stringify({ type: "pi-env-request", session }));
				opened();
			});
			socket.addEventListener("error", () => failed(new Error("request channel failed")));
		}),
	};
	const framer = new Framer((frame) => {
		process.stdout.write(frame);
		if (kind(frame) === RESULT || kind(frame) === ERROR) {
			const id = idOf(frame);
			if (busy.get(id) === channel) {
				busy.delete(id);
				idle.push(channel);
			}
		}
	});
	socket.addEventListener("message", (event) => framer.push(Buffer.from(event.data as ArrayBuffer)));
	socket.addEventListener("close", () => {
		const at = idle.indexOf(channel);
		if (at >= 0) idle.splice(at, 1);
	});
	return channel;
}

const control = new WebSocket(url, "pi-server.client.v2");
control.binaryType = "arraybuffer";
const queued: Buffer[] = [];
control.addEventListener("open", () => {
	control.send(JSON.stringify({ type: "pi-env", token, mode: "streams" }));
	for (const frame of queued.splice(0)) control.send(frame);
});
control.addEventListener("message", (event) => {
	if (typeof event.data === "string") {
		session = (JSON.parse(event.data) as { session: string }).session;
		for (let index = 0; index < WARM; index++) idle.push(openRequestChannel());
		sessionKnown();
		return;
	}
	// The sync line and the control channel's frames: a byte stream, passed on as it is.
	process.stdout.write(Buffer.from(event.data as ArrayBuffer));
});
control.addEventListener("close", (event) => {
	process.stderr.write(`ws-streams-bridge: control channel closed (${event.code})\n`);
	process.exit(0);
});
control.addEventListener("error", () => {
	process.stderr.write("ws-streams-bridge: control channel failed\n");
	process.exit(1);
});

function sendControl(frame: Buffer): void {
	if (control.readyState === WebSocket.OPEN) control.send(frame);
	else queued.push(frame);
}

async function sendRequest(frame: Buffer): Promise<void> {
	await sessionReady;
	const channel = idle.pop() ?? openRequestChannel();
	busy.set(idOf(frame), channel);
	await channel.open;
	channel.socket.send(frame);
}

// Requests keep their order: a request is sent once the one before it was.
const stdin = new Framer((frame) => {
	const type = kind(frame);
	const copy = Buffer.from(frame);
	if (type === REQUEST && !CONTROL_OPS.has(opOf(copy) ?? "")) {
		pending = pending.then(() => sendRequest(copy));
	} else if (type === CANCEL && busy.has(idOf(copy))) {
		pending = pending.then(() => busy.get(idOf(copy))?.socket.send(copy));
	} else {
		pending = pending.then(() => sendControl(copy));
	}
});
process.stdin.on("data", (chunk: Buffer) => stdin.push(chunk));
process.stdin.on("end", () => {
	for (const channel of [...idle, ...busy.values()]) channel.socket.close(1000);
	control.close(1000);
});
