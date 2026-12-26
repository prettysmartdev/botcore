import type { Selector, Update } from "../core/index.js";
import { active } from "../wire/index.js";
import type { Conn } from "../wire/index.js";

export const never: AbortSignal = new AbortController().signal;

export interface SubscribeOptions {
  /**
   * Where to start: right after a cursor that an earlier subscription gave, with any selector.
   * An empty one is the same as none.
   */
  cursor?: string | undefined;
  /** Where to start without a cursor: with what is stored from "now" on, the default, or with the first event of every thread. */
  start?: "now" | "beginning" | undefined;
  /** Ends the subscription. The loop then throws its reason. */
  signal?: AbortSignal | undefined;
}

/**
 * Follows a set of threads. Iterating it gives what happens, as it happens. One loop uses it at a
 * time.
 *
 * When the connection breaks, it connects again and goes on where it was, without an error. An
 * error is the end of the signal, a refusal by botcore, `not_found` if a thread that the
 * selector names is or gets deleted, or that no connection could be made in the first few
 * seconds.
 *
 * No span lasts as long as the subscription. Each connection that it makes is a short one,
 * "client.subscribe", below the span that was active when the loop began.
 *
 * The loop can take its time. If it is too slow, it misses early text and nothing else. After
 * it has ended, another loop goes on after the last update.
 */
export class Subscription implements AsyncIterable<Update> {
  readonly #conn: Conn;
  readonly #selector: Selector;
  readonly #beginning: boolean;
  readonly #signal: AbortSignal;
  #cursor: string;

  /** Made by {@link Client.subscribe}. */
  constructor(conn: Conn, selector: Selector, { cursor = "", start = "now", signal = never }: SubscribeOptions) {
    this.#conn = conn;
    this.#selector = selector;
    this.#cursor = cursor;
    this.#beginning = start === "beginning";
    this.#signal = signal;
  }

  /**
   * The place after the last update. It is empty if there was none and the subscription didn't
   * start from a cursor.
   */
  get cursor(): string {
    return this.#cursor;
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<Update, void> {
    const from = { selector: this.#selector, cursor: this.#cursor, beginning: this.#beginning };
    for await (const update of this.#conn.subscribe(this.#signal, from, active())) {
      if (update.type !== "text") this.#cursor = update.cursor;
      yield update;
    }
  }
}
