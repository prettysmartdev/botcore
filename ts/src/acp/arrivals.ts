import type { Permission, Stop } from "./events.js";

/** One thing the agent sent during a prompt. */
export type Item =
  /** A piece of a message. */
  | { kind: "text"; id: string; text: string }
  | Report
  | { kind: "permission"; permission: PermissionRequest }
  | Done;

/** Something to store as an event. */
export interface Report {
  kind: "event";
  type: string;
  id: string;
  data: unknown;
}

/** The prompt's answer. */
export interface Done {
  kind: "done";
  stop: Stop;
  /** Set if the prompt failed. */
  error?: Error;
}

/** A request that the agent waits for. */
export interface PermissionRequest {
  question: Permission;
  /** Ends when the agent stops waiting. */
  signal: AbortSignal;
  /** Takes one answer: an option's id, or "" for cancelled. */
  reply(option: string): void;
}

/**
 * Holds what the agent sent until it is stored. It has no limit: what bounds it is that a turn
 * stops when botcore can't store for longer than its lease.
 */
export class Arrivals {
  readonly #items: Item[] = [];
  #closed = false;
  #arrived: (() => void) | undefined;

  push(item: Item): void {
    if (this.#closed) return refuse(item);
    this.#items.push(item);
    this.#arrived?.();
  }

  /** The oldest item, which stays in the arrivals. */
  get first(): Item | undefined {
    return this.#items[0];
  }

  drop(): void {
    this.#items.shift();
  }

  /** Waits until there is an item, or until the time, which is one of performance.now(). */
  async wait(until = Infinity): Promise<void> {
    if (this.#items.length > 0) return;
    let timer: NodeJS.Timeout | undefined;
    await new Promise<void>((resolve) => {
      this.#arrived = resolve;
      if (until !== Infinity) timer = setTimeout(resolve, Math.max(until - performance.now(), 0));
    });
    clearTimeout(timer);
    this.#arrived = undefined;
  }

  /** Answers the requests that are left as cancelled, and later ones too. */
  close(): void {
    this.#closed = true;
    this.#items.splice(0).forEach(refuse);
  }
}

export function refuse(item: Item): void {
  if (item.kind === "permission") item.permission.reply("");
}
