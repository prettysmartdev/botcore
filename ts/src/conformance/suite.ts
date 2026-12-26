import { context, trace } from "@opentelemetry/api";

import type { Ref } from "@botcore/sdk/runtime";

/** What the runner reports when the SDK called the runtime. */
export interface Note {
  what: "open" | "run" | "stopped" | "pause" | "close" | "deleted";
  thread: string;
  turn?: string;
  scope?: string[];
  refs?: Record<string, Ref>;
  last_seq?: number;
  epoch?: number;
  code?: "cancelled" | "lease_lost" | "stopping";
}

/** The suite's side of a runner: where it reports what it does, waits, and has its tools' work done. */
export class Suite {
  constructor(readonly url: string) {}

  /**
   * Makes a call and returns the text of the answer. Any status but 2xx is an error whose message is
   * that text: that is how a scenario makes a runtime fail.
   */
  async #post(path: string, body: unknown, signal?: AbortSignal): Promise<string> {
    const res = await fetch(this.url + path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body, (_key, value: unknown) => (typeof value === "bigint" ? rawJSON(String(value)) : value)),
      signal: signal ?? null,
    });
    const text = await res.text();
    if (!res.ok) throw new Error(text.trim());
    return text;
  }

  async note(note: Note, signal?: AbortSignal): Promise<void> {
    await this.#post("/note", note, signal);
  }

  /** Says that the work of a step is about to be done. */
  async ran(work: { thread: string; turn: string; key: string; attempt: number; idempotency_key: string }, signal?: AbortSignal): Promise<void> {
    const span = trace.getSpanContext(context.active())?.spanId;
    await this.#post("/ran", { ...work, span }, signal);
  }

  /** Waits until a gate is open. */
  async pass(gate: string, signal?: AbortSignal): Promise<void> {
    await this.#post("/gate", { name: gate }, signal);
  }

  /** Has a tool's work done and returns its result. */
  async tool(
    call: { tool: string; call_id: string; arguments: unknown; idempotency_key: string; unknown: boolean },
    signal: AbortSignal,
  ): Promise<unknown> {
    return JSON.parse(await this.#post("/tool", call, signal));
  }
}

// Node 22 has it, and TypeScript's library doesn't know it yet.
const { rawJSON } = JSON as unknown as { rawJSON(text: string): unknown };
