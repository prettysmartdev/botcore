import type { Event } from "./index.js";

/** A piece of a step's text that isn't stored yet. The same text comes later in a "step.text" event. */
export interface EarlyText {
  thread: string;
  turn: string;
  stepKey: string;
  /** Which run of the step it is from. A higher one makes the text of the lower ones void. */
  attempt: number;
  /** Where the piece starts in the text of this attempt, in bytes of UTF-8. */
  offset: number;
  text: string;
}

/** The text that a step has produced so far. */
export interface StepText {
  thread: string;
  turn: string;
  stepKey: string;
  attempt: number;
  /**
   * Where the text starts, in bytes of UTF-8. It is 0 unless the reader joined in the middle and
   * didn't read the events from before.
   */
  offset: number;
  text: string;
}

/**
 * One thing that a subscription says.
 *
 * - `event`: a stored event. The events of a thread come in the order of their `seq`.
 * - `text`: text that isn't stored yet. It can be missing, and it comes again in a "step.text"
 *   event. {@link Texts} puts the two together.
 * - `checkpoint`: only a new cursor. `live` says that everything that was stored so far has come.
 * - `reload`: the cursor was from before the store lost commits or was moved. Drop what you have
 *   of these threads and read it again. The subscription goes on by itself with what is stored
 *   from now on, which can be in both.
 *
 * `cursor` is the place after the update. Keep the one of the last update that you are done
 * with, to go on from there later.
 */
export type Update =
  | { type: "event"; cursor: string; event: Event }
  | { type: "text"; text: EarlyText }
  | { type: "checkpoint"; cursor: string; live: boolean }
  | { type: "reload"; cursor: string };

interface Kept {
  step: StepText;
  /** Where the text ends, in bytes. */
  end: number;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

/**
 * Puts early and stored text together, so that nothing is missing or there twice. It keeps the
 * text of turns that run, and lets go of it when they end.
 */
export class Texts {
  /** By thread, so that the end of a turn doesn't look at the steps of every thread. */
  readonly #threads = new Map<string, Map<string, Kept>>();

  /** Takes an update of a subscription. If it changed the text of a step, that is returned. */
  add(update: Update): StepText | undefined {
    switch (update.type) {
      case "event":
        return this.addEvent(update.event);
      case "text":
        return this.addEarly(update.text);
      case "reload":
        this.clear();
    }
    return undefined;
  }

  /**
   * Takes a stored event. If it changed the text of a step, that is returned. The text becomes
   * empty when a step runs again.
   */
  addEvent({ thread, turn, stepKey, type, data }: Omit<Event, "json">): StepText | undefined {
    if (type === "turn.ended") {
      const steps = this.#threads.get(thread);
      for (const [key, { step }] of steps ?? []) if (step.turn === turn) steps!.delete(key);
      if (steps?.size === 0) this.#threads.delete(thread);
    }
    if (type !== "step.text" && type !== "step.retried") return undefined;
    const { attempt = 0, offset = 0, text = "" } = (data ?? {}) as Partial<EarlyText>;
    return this.#add({ thread, turn, stepKey, attempt, offset, text }, true);
  }

  /** Takes a piece of early text. If it changed the text of a step, that is returned. */
  addEarly({ thread, turn, stepKey, attempt, offset, text }: EarlyText): StepText | undefined {
    return this.#add({ thread, turn, stepKey, attempt, offset, text }, false);
  }

  /** Forgets everything, as a reader has to after a reload. */
  clear(): void {
    this.#threads.clear();
  }

  #add(piece: EarlyText, stored: boolean): StepText | undefined {
    const key = JSON.stringify([piece.turn, piece.stepKey]);
    const has = this.#threads.get(piece.thread)?.get(key);
    if (has && piece.attempt < has.step.attempt) return undefined;
    const bytes = encoder.encode(piece.text);
    const end = piece.offset + bytes.length;
    const same = has?.step.attempt === piece.attempt;
    if (has && same) {
      if (end <= has.end) return undefined;
      if (piece.offset <= has.end) {
        has.step.text += decoder.decode(bytes.subarray(has.end - piece.offset));
        has.end = end;
        return { ...has.step };
      }
    }
    // What comes before it is missing, and will be stored soon.
    if (!stored && (same || piece.offset > 0)) return undefined;
    let steps = this.#threads.get(piece.thread);
    if (!steps) this.#threads.set(piece.thread, (steps = new Map()));
    steps.set(key, { step: piece, end });
    return piece.text || has?.step.text ? { ...piece } : undefined;
  }
}
