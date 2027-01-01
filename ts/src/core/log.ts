import { BotcoreError, TransportError } from "./errors.js";

/** What the runner logs to. `console` is one, and so are most logging libraries' loggers with a small wrapper. */
export interface Logger {
  debug(message: string, fields?: Record<string, unknown>): void;
  info(message: string, fields?: Record<string, unknown>): void;
  warn(message: string, fields?: Record<string, unknown>): void;
  error(message: string, fields?: Record<string, unknown>): void;
}

// What botcore refused, or that it can't be reached, is all in the message. The stack of any other
// error says where in the agent it comes from.
const said = (v: unknown) => (v instanceof BotcoreError || v instanceof TransportError ? v.message : v);

// Logs belong on stderr: a runner's stdout may be read by a program.
const line = (level: string) => (message: string, fields?: Record<string, unknown>) =>
  console.error(
    `${new Date().toISOString()} ${level} ${message}`,
    fields ? Object.fromEntries(Object.entries(fields).map(([k, v]) => [k, said(v)])) : "",
  );

/** Writes everything but debug messages to stderr. */
export const defaultLogger: Logger = {
  debug() {},
  info: line("INFO"),
  warn: line("WARN"),
  error: line("ERROR"),
};

/** A Logger with fields that go with every message. */
export class Log implements Logger {
  constructor(
    readonly out: Logger,
    readonly fields: Record<string, unknown> = {},
  ) {}

  with(fields: Record<string, unknown>): Log {
    return new Log(this.out, { ...this.fields, ...fields });
  }

  debug(message: string, fields?: Record<string, unknown>): void {
    this.out.debug(message, { ...this.fields, ...fields });
  }
  info(message: string, fields?: Record<string, unknown>): void {
    this.out.info(message, { ...this.fields, ...fields });
  }
  warn(message: string, fields?: Record<string, unknown>): void {
    this.out.warn(message, { ...this.fields, ...fields });
  }
  error(message: string, fields?: Record<string, unknown>): void {
    this.out.error(message, { ...this.fields, ...fields });
  }
}
