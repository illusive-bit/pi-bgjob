/**
 * bgjob — Claude-Code-shell-style deferred execution for long-running commands.
 *
 * Three tools give the model a spawn → poll → kill loop without blocking its
 * turn on the built-in bash tool:
 *
 *   bg_start(command, label?, timeout_s?)  spawn a shell command detached and
 *                                          return a job handle (j1, j2, …) at once
 *   bg_check(job_id?, wait_s?)             poll one job (state + output delta) or
 *                                          list all; wait_s blocks server-side up to
 *                                          that many seconds for a change
 *   bg_kill(job_id)                        terminate a job (idempotent)
 *
 * This is the cheap shell-process path, not a subagent. Design notes:
 *
 * - Pure pull model: nothing is pushed when a job finishes; the model polls on
 *   its own cadence, which is the "interval of its choice".
 * - Jobs live in memory only. Children are spawned detached and unref'd
 *   and are killed on session_shutdown. Nothing persists across
 *   pi restarts, and the in-memory job maps are lost on /reload (documented
 *   caveat, not fixed).
 * - Output cap: 64KB ring buffer per job (head+tail retention) with an explicit
 *   `… [N bytes elided] …` truncation marker. bg_check displays at most 8KB
 *   per poll so a huge log cannot blow the context.
 * - Termination race: output and exit codes are buffered as events arrive, so a
 *   process that exits between polls is never lost — the next bg_check returns
 *   its final output and exit code.
 * - Max lifetime: 30 minutes by default; a job past it is marked `timeout` and
 *   killed. Finished jobs auto-expire 30 minutes after they finish.
 */

import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

const RING_CAP = 64 * 1024; // per-job stdout/stderr retention (head+tail)
const STDERR_CAP = 16 * 1024; // stderr kept separately for failure reports
const DISPLAY_CAP = 8 * 1024; // max output bytes shown per bg_check
const LAST_LINES = 20; // lines shown on a first check of a running job
const DEFAULT_TIMEOUT_S = 1800; // 30 minutes
const MIN_TIMEOUT_S = 1;
const MAX_TIMEOUT_S = 86400;
const MAX_WAIT_S = 300;
const EXPIRE_AFTER_MS = 30 * 60 * 1000; // finished jobs expire after 30 minutes
const POLL_MS = 150; // granularity of the blocking wait in bg_check
const KILL_ESCALATE_MS = 2000; // SIGTERM → SIGKILL delay for bg_kill and timeouts
const SHUTDOWN_GRACE_MS = 1000; // SIGTERM → SIGKILL delay when pi exits

const ELIDED_MARK = (n: number) => `… [${n} bytes elided] …`;

type JobStatus = "running" | "done" | "failed" | "timeout" | "killed";

interface Job {
	id: string;
	label: string;
	command: string;
	child: ChildProcessWithoutNullStreams | null;
	status: JobStatus;
	exitCode: number | null;
	startedAt: number;
	finishedAt: number | null;
	timeoutMs: number;
	timer: ReturnType<typeof setTimeout> | null;
	out: RingBuffer;
	errRing: RingBuffer;
	reportedBytes: number;
	hasReported: boolean;
}

/** Fixed-capacity buffer retaining the first half and the last half of a stream. */
class RingBuffer {
	private readonly cap: number;
	private headParts: Buffer[] = [];
	private headLen = 0;
	private tailParts: Buffer[] = [];
	private tailLen = 0;
	total = 0;

	constructor(cap: number) {
		this.cap = cap;
	}

	push(data: Buffer): void {
		if (data.length === 0) return;
		this.total += data.length;
		const half = this.cap / 2;
		if (this.headLen < half) {
			const room = half - this.headLen;
			const take = data.length <= room ? data : data.subarray(0, room);
			this.headParts.push(take);
			this.headLen += take.length;
			if (take.length < data.length) this.pushTail(data.subarray(take.length));
		} else {
			this.pushTail(data);
		}
	}

	private pushTail(data: Buffer): void {
		const half = this.cap / 2;
		if (this.tailLen + data.length <= half) {
			this.tailParts.push(data);
			this.tailLen += data.length;
			return;
		}
		const merged = Buffer.concat([...this.tailParts, data]);
		this.tailParts = [merged.subarray(Math.max(0, merged.length - half))];
		this.tailLen = this.tailParts[0].length;
	}

	/** Retained bytes in [from, to), split around any elided gap. */
	slice(from: number, to: number): { head: Buffer; tail: Buffer; gap: number } {
		const headEnd = this.headLen;
		const tailStart = Math.max(0, this.total - this.tailLen);
		if (to <= headEnd) return { head: this.range(this.headParts, 0, from, to), tail: Buffer.alloc(0), gap: 0 };
		if (from >= tailStart) return { head: Buffer.alloc(0), tail: this.range(this.tailParts, tailStart, from, to), gap: 0 };
		const head = this.range(this.headParts, 0, Math.max(from, 0), Math.min(to, headEnd));
		const tail = this.range(this.tailParts, tailStart, Math.max(from, tailStart), to);
		const gap = Math.max(0, Math.min(to, tailStart) - Math.max(from, headEnd));
		return { head, tail, gap };
	}

	private range(parts: Buffer[], base: number, from: number, to: number): Buffer {
		const out: Buffer[] = [];
		let off = base;
		for (const p of parts) {
			const start = off;
			const end = off + p.length;
			off = end;
			if (end <= from || start >= to) continue;
			out.push(p.subarray(Math.max(0, from - start), Math.min(p.length, to - start)));
		}
		return Buffer.concat(out);
	}
}

function fmtDur(ms: number): string {
	const s = ms / 1000;
	if (s < 60) return `${s.toFixed(1)}s`;
	const m = Math.floor(s / 60);
	return `${m}m${String(Math.round(s - m * 60)).padStart(2, "0")}s`;
}

function fmtBytes(n: number): string {
	return n < 1024 ? `${n}B` : `${(n / 1024).toFixed(1)}KB`;
}

/** Render retained bytes as text, capping display and marking every elided gap. */
function renderSlice(head: Buffer, tail: Buffer, gap: number, cap: number): string {
	let h = head;
	let t = tail;
	let elided = gap;
	const full = head.length + gap + tail.length;
	if (full > cap) {
		const half = Math.floor(cap / 2);
		const keepH = Math.min(h.length, half);
		const keepT = Math.min(t.length, half);
		elided += h.length - keepH + (t.length - keepT);
		h = h.subarray(0, keepH);
		t = t.subarray(Math.max(0, t.length - keepT));
	}
	const pieces: string[] = [];
	if (h.length) pieces.push(h.toString("utf8"));
	if (elided > 0) pieces.push(ELIDED_MARK(elided));
	if (t.length) pieces.push(t.toString("utf8"));
	return pieces.join("");
}

function sleep(ms: number): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, ms));
}

function isInt(v: unknown): v is number {
	return typeof v === "number" && Number.isInteger(v);
}

export default function bgjob(pi: ExtensionAPI) {
	// Job state is per-extension-instance (per session). It is never persisted:
	// a /reload or pi restart starts with an empty map — documented caveat.
	const jobs = new Map<string, Job>();
	let nextJobId = 1;
	let lastCtx: ExtensionContext | null = null;
	let shuttingDown = false;

	function updateStatus(): void {
		if (!lastCtx) return;
		const live = [...jobs.values()].filter((j) => !isExpired(j));
		const running = live.filter((j) => j.status === "running").length;
		const finished = live.length - running;
		lastCtx.ui.setStatus("bgjob", live.length ? `⏳ ${running} running / ${finished} done` : undefined);
	}

	function isExpired(job: Job, now = Date.now()): boolean {
		return job.status !== "running" && job.finishedAt !== null && now - job.finishedAt > EXPIRE_AFTER_MS;
	}

	function pruneExpired(): void {
		const now = Date.now();
		let changed = false;
		for (const job of jobs.values()) {
			if (isExpired(job, now)) {
				jobs.delete(job.id);
				changed = true;
			}
		}
		if (changed) updateStatus();
	}

	function finalize(job: Job, status: JobStatus): void {
		job.status = status;
		job.finishedAt ??= Date.now();
		if (job.timer) {
			clearTimeout(job.timer);
			job.timer = null;
		}
		if (shuttingDown) return; // the session is closing; nothing left to report to
		pi.appendEntry("bgjob", {
			event: "finish",
			id: job.id,
			label: job.label,
			status,
			exit_code: job.exitCode,
			elapsed_ms: job.finishedAt - job.startedAt,
			output_bytes: job.out.total,
		});
		updateStatus();
	}

	function killChild(job: Job): void {
		const child = job.child;
		if (!child || child.exitCode !== null || child.signalCode !== null || !child.pid) return;
		const send = (signal: NodeJS.Signals) => {
			try {
				// Detached children lead their own process group; kill the group
				// so shell wrappers and their descendants do not orphan.
				process.kill(-child.pid, signal);
			} catch {
				try {
					child.kill(signal);
				} catch {
					// Already gone.
				}
			}
		};
		send("SIGTERM");
		const escalate = setTimeout(() => send("SIGKILL"), KILL_ESCALATE_MS);
		escalate.unref();
	}

	/** True while any process in the job's group is still alive. */
	function groupAlive(pid: number): boolean {
		try {
			process.kill(-pid, 0);
			return true;
		} catch {
			return false;
		}
	}

	/**
	 * Shutdown path: SIGTERM every unfinished group, give them a short grace
	 * period, then SIGKILL survivors. Must be awaited: killChild's unref'd
	 * escalation timer never fires once pi has exited.
	 */
	async function killAllAndWait(targets: Job[]): Promise<void> {
		const pids = targets.map((j) => j.child?.pid).filter((p): p is number => p !== undefined && groupAlive(p));
		const signalAll = (signal: NodeJS.Signals) => {
			for (const pid of pids) {
				try {
					process.kill(-pid, signal);
				} catch {
					// Already gone.
				}
			}
		};
		signalAll("SIGTERM");
		const deadline = Date.now() + SHUTDOWN_GRACE_MS;
		while (pids.some(groupAlive) && Date.now() < deadline) await sleep(25);
		signalAll("SIGKILL");
	}

	function stateText(job: Job, now = Date.now()): string {
		switch (job.status) {
			case "running":
				return `running ${fmtDur(now - job.startedAt)}`;
			case "done":
				return `done (exit ${job.exitCode}, ${fmtDur((job.finishedAt ?? now) - job.startedAt)})`;
			case "failed":
				return `failed (exit ${job.exitCode ?? "?"}, ${fmtDur((job.finishedAt ?? now) - job.startedAt)})`;
			case "timeout":
				return `timeout (killed after ${fmtDur((job.finishedAt ?? now) - job.startedAt)})`;
			case "killed":
				return `killed (${fmtDur((job.finishedAt ?? now) - job.startedAt)})`;
		}
	}

	function reminderLine(exceptId: string | undefined): string {
		const others = [...jobs.values()].filter((j) => j.id !== exceptId && !isExpired(j));
		if (others.length === 0) return "";
		return `other jobs: ${others.map((j) => `${j.id} "${j.label}" · ${stateText(j)}`).join(" · ")}`;
	}

	function renderJob(job: Job, opts: { waitTimedOut: boolean }): string {
		const now = Date.now();
		const lines: string[] = [`${job.id} "${job.label}" · ${stateText(job, now)} · ${fmtBytes(job.out.total)} output`];

		if (!job.hasReported) {
			if (job.status === "running") {
				const { head, tail, gap } = job.out.slice(0, job.out.total);
				const text = renderSlice(head, tail, gap, DISPLAY_CAP);
				const shown = text.split("\n").slice(-LAST_LINES).join("\n");
				lines.push(`── last ${LAST_LINES} lines ──`, shown || "(no output yet)");
			} else {
				const { head, tail, gap } = job.out.slice(0, job.out.total);
				lines.push("── output ──", renderSlice(head, tail, gap, DISPLAY_CAP) || "(no output)");
				if (job.status === "failed" && job.errRing.total > 0) {
					const start = Math.max(0, job.errRing.total - 4096);
					const err = job.errRing.slice(start, job.errRing.total);
					lines.push("── stderr (tail) ──", renderSlice(err.head, err.tail, err.gap, 4096));
				}
			}
			job.hasReported = true;
			job.reportedBytes = job.out.total;
		} else {
			const delta = job.out.total - job.reportedBytes;
			if (delta > 0) {
				const { head, tail, gap } = job.out.slice(job.reportedBytes, job.out.total);
				lines.push("── new output ──", renderSlice(head, tail, gap, DISPLAY_CAP));
				job.reportedBytes = job.out.total;
			} else if (opts.waitTimedOut && job.status === "running") {
				lines.push(`still running (${fmtDur(now - job.startedAt)}), no new output since last check`);
			} else {
				lines.push("no new output since last check");
			}
		}

		if (job.status === "running") {
			lines.push(`hint: use bg_check("${job.id}", wait_s=30) to block until change`);
		}
		const reminder = reminderLine(job.id);
		if (reminder) lines.push(reminder);
		return lines.join("\n");
	}

	function textResult(text: string) {
		return { content: [{ type: "text" as const, text }], details: undefined };
	}
	function errorResult(text: string) {
		return { content: [{ type: "text" as const, text }], details: undefined, isError: true };
	}

	function defaultLabel(command: string): string {
		const first = command.trim().split(/\s+/)[0] ?? "job";
		return first.length > 24 ? `${first.slice(0, 24)}…` : first;
	}

	pi.registerTool({
		name: "bg_start",
		label: "Background start",
		description:
			"Start a shell command as a detached background process and return a job handle (j1, j2, …) immediately. " +
			"The command is still running when this tool returns — it does not imply completion. Poll it with bg_check, " +
			"terminate it with bg_kill. Use this instead of the blocking bash tool for builds, servers, watchers or " +
			"anything else that takes more than a few seconds.",
		promptSnippet: "Spawn a shell command in the background; returns a job handle at once",
		promptGuidelines: [
			"Long-running commands (builds, dev servers, watchers, large downloads) belong in bg_start, not the bash tool: bg_start returns a job handle immediately while the command keeps running.",
			"Spawn → poll → kill loop: bg_start(command) gives a job id like j3; bg_check(\"j3\") shows state and output; bg_check(\"j3\", wait_s=30) blocks up to 30s until the job's state or output changes; bg_kill(\"j3\") terminates it.",
			"A bg_start result never means the command finished — always poll bg_check until the job reports done, failed, killed or timeout.",
		],
		executionMode: "parallel",
		parameters: Type.Object({
			command: Type.String({ description: "Shell command to run in the background" }),
			label: Type.Optional(Type.String({ description: "Short name for the job (default: first word of the command)" })),
			timeout_s: Type.Optional(
				Type.Number({ description: `Max lifetime in seconds before the job is killed (default ${DEFAULT_TIMEOUT_S}, 1–${MAX_TIMEOUT_S})` }),
			),
		}),
		async execute(_id, params, _signal, _onUpdate, ctx) {
			lastCtx = ctx;
			const command = typeof params.command === "string" ? params.command.trim() : "";
			if (!command) return errorResult("bg_start: command is required and must not be empty");
			if (params.label !== undefined && (typeof params.label !== "string" || !params.label.trim()))
				return errorResult("bg_start: label must be a non-empty string");
			let timeoutMs = DEFAULT_TIMEOUT_S * 1000;
			if (params.timeout_s !== undefined) {
				if (!isInt(params.timeout_s) || params.timeout_s < MIN_TIMEOUT_S || params.timeout_s > MAX_TIMEOUT_S)
					return errorResult(`bg_start: timeout_s must be an integer ${MIN_TIMEOUT_S}–${MAX_TIMEOUT_S}`);
				timeoutMs = params.timeout_s * 1000;
			}

			const id = `j${nextJobId++}`;
			const job: Job = {
				id,
				label: params.label?.trim() || defaultLabel(command),
				command,
				child: null,
				status: "running",
				exitCode: null,
				startedAt: Date.now(),
				finishedAt: null,
				timeoutMs,
				timer: null,
				out: new RingBuffer(RING_CAP),
				errRing: new RingBuffer(STDERR_CAP),
				reportedBytes: 0,
				hasReported: false,
			};

			const child = spawn(command, {
				shell: true,
				detached: true,
				cwd: ctx.cwd,
				stdio: ["ignore", "pipe", "pipe"],
			});
			job.child = child;
			child.stdout?.on("data", (chunk: Buffer) => job.out.push(chunk));
			child.stderr?.on("data", (chunk: Buffer) => job.errRing.push(chunk));
			child.on("error", () => {
				if (job.status === "running") {
					job.exitCode = null;
					finalize(job, "failed");
				}
			});
			// "close" fires after the stdio pipes drain, so the final output and
			// exit code are buffered before the job is marked finished — a process
			// that exits between polls is never lost.
			child.on("close", (code) => {
				job.exitCode = code;
				if (job.status === "running") finalize(job, code === 0 ? "done" : "failed");
				else {
					job.finishedAt ??= Date.now();
					updateStatus();
				}
			});
			child.unref();

			job.timer = setTimeout(() => {
				if (job.status === "running") {
					finalize(job, "timeout");
					killChild(job);
				}
			}, timeoutMs);
			job.timer.unref();

			jobs.set(id, job);
			pi.appendEntry("bgjob", { event: "start", id, label: job.label, command, timeout_s: Math.round(timeoutMs / 1000) });
			updateStatus();

			return textResult(
				[
					`${id} started: "${job.label}" — ${command}`,
					`max lifetime ${Math.round(timeoutMs / 1000)}s; the command is running, not finished`,
					`poll with bg_check("${id}"), or bg_check("${id}", wait_s=30) to block until it changes`,
				].join("\n"),
			);
		},
	});

	pi.registerTool({
		name: "bg_check",
		label: "Background check",
		description:
			"Check background jobs started with bg_start. With job_id: state, elapsed time and output since the last " +
			"check (pass wait_s to block server-side until the job's state or output changes). Without job_id: a compact " +
			"list of all live jobs.",
		promptSnippet: "Poll background jobs: one job's state/output, or list all",
		promptGuidelines: [
			"Poll background jobs with bg_check(job_id); wait_s (0–300, default 0) blocks until the job's state or output changes, so you can wait for a build to finish without burning turns.",
			"bg_check with no job_id lists every live job; finished jobs auto-expire 30 minutes after they finish.",
		],
		executionMode: "parallel",
		parameters: Type.Object({
			job_id: Type.Optional(Type.String({ description: "Job handle from bg_start, e.g. j3. Omit to list all jobs." })),
			wait_s: Type.Optional(Type.Number({ description: `Block up to this many seconds waiting for a state/output change (integer 0–${MAX_WAIT_S}, default 0)` })),
		}),
		async execute(_id, params, signal, _onUpdate, ctx) {
			lastCtx = ctx;
			pruneExpired();
			let waitMs = 0;
			if (params.wait_s !== undefined) {
				if (!isInt(params.wait_s) || params.wait_s < 0 || params.wait_s > MAX_WAIT_S)
					return errorResult(`bg_check: wait_s must be an integer 0–${MAX_WAIT_S}`);
				waitMs = params.wait_s * 1000;
			}

			if (params.job_id === undefined) {
				const live = [...jobs.values()].filter((j) => !isExpired(j));
				if (live.length === 0) return textResult("no jobs yet — bg_start(cmd, label) to spawn one");
				const lines = [`${live.length} job${live.length === 1 ? "" : "s"}:`];
				for (const job of live) {
					lines.push(
						job.status === "running"
							? `${job.id} "${job.label}" · ${stateText(job)} · ${fmtBytes(job.out.total)} output`
							: `${job.id} "${job.label}" · ${stateText(job)}`,
					);
				}
				lines.push(`hint: bg_check("<job_id>") for output, bg_check("<job_id>", wait_s=30) to block until change`);
				return textResult(lines.join("\n"));
			}

			const job = jobs.get(params.job_id);
			if (!job) return errorResult(`bg_check: unknown job "${params.job_id}" — bg_check() lists live jobs`);

			if (waitMs > 0 && job.status === "running") {
				const baseStatus = job.status;
				const baseBytes = job.out.total;
				const deadline = Date.now() + waitMs;
				while (Date.now() < deadline && !signal?.aborted) {
					if (job.status !== baseStatus || job.out.total !== baseBytes) break;
					await sleep(POLL_MS);
				}
				if (job.status === baseStatus && job.out.total === baseBytes && !signal?.aborted) {
					// Waited the full window with no change.
					return textResult(
						[
							`${job.id} "${job.label}" · still running (${fmtDur(Date.now() - job.startedAt)}), no new output since last check`,
							`hint: use bg_check("${job.id}", wait_s=30) to block until change`,
							reminderLine(job.id),
						]
							.filter(Boolean)
							.join("\n"),
					);
				}
			}

			return textResult(renderJob(job, { waitTimedOut: waitMs > 0 }));
		},
	});

	pi.registerTool({
		name: "bg_kill",
		label: "Background kill",
		description:
			"Terminate a background job started with bg_start. Marks the job killed and kills its process group. " +
			"Idempotent: killing an already-finished job just reports its final state.",
		promptSnippet: "Terminate a background job",
		promptGuidelines: ["Stop a runaway background job with bg_kill(job_id); it is safe to call on finished jobs."],
		executionMode: "parallel",
		parameters: Type.Object({
			job_id: Type.String({ description: "Job handle from bg_start, e.g. j3" }),
		}),
		async execute(_id, params, _signal, _onUpdate, ctx) {
			lastCtx = ctx;
			const job = jobs.get(params.job_id);
			if (!job) return textResult(`bg_kill: unknown job "${params.job_id}" — bg_check() lists live jobs`);
			if (job.status === "running") {
				finalize(job, "killed");
				killChild(job);
				return textResult(`${job.id} "${job.label}" killed`);
			}
			return textResult(`${job.id} "${job.label}" already finished: ${stateText(job)}`);
		},
	});

	// Idempotent: kills every live child once, then empties the map.
	pi.on("session_shutdown", async (_event, ctx) => {
		if (shuttingDown) return;
		shuttingDown = true;
		// Running jobs, plus ones killed so recently that their SIGKILL is still pending.
		const targets = [...jobs.values()].filter(
			(j) =>
				j.status === "running" ||
				((j.status === "killed" || j.status === "timeout") && Date.now() - (j.finishedAt ?? 0) <= KILL_ESCALATE_MS),
		);
		for (const job of jobs.values()) {
			if (job.timer) clearTimeout(job.timer);
		}
		jobs.clear();
		lastCtx = null;
		ctx.ui.setStatus("bgjob", undefined);
		await killAllAndWait(targets);
	});
}