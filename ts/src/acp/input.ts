import type { Message } from "../core/index.js";
import { isObject, members } from "./json.js";

/** Turns a message into text for the prompt. */
export function renderInput({ role, text }: Message): string {
  if (role === "user" || role === "") return text;
  if (role === "child") return renderChild(text);
  return `Message from ${role}:\n${text}`;
}

/** Describes how a child thread ended. The text is the JSON that botcore makes of it. */
function renderChild(text: string): string {
  let child: unknown;
  try {
    child = JSON.parse(text);
  } catch {
    // It is shown as it is.
  }
  if (!isObject(child) || typeof child.thread_id !== "string" || !child.thread_id) {
    return `A child thread of this conversation has finished:\n${text}`;
  }
  let out = `The child thread ${child.thread_id} of this conversation has finished. Its status is ${JSON.stringify(child.status ?? "")}.`;
  if (child.error) out += `\nError: ${child.error as string}`;
  if (child.result !== undefined && child.result !== null) {
    out += `\nResult:\n${typeof child.result === "string" ? child.result : members(text).result}`;
  }
  return out;
}
