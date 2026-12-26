import { onAbort } from "../core/index.js";

/** A list that one reader waits on. */
export class Queue<T> {
  #items: T[] = [];
  #wake: (() => void) | undefined;

  push(item: T): void {
    this.#items.push(item);
    this.#wake?.();
  }

  /** Returns the next item, or undefined when the signal ends. */
  async next(signal: AbortSignal): Promise<T | undefined> {
    while (this.#items.length === 0 && !signal.aborted) {
      await new Promise<void>((resolve) => {
        this.#wake = resolve;
        onAbort(signal, resolve);
      });
    }
    return signal.aborted ? undefined : this.#items.shift();
  }
}
