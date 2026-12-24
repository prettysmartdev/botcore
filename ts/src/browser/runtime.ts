// What a bundler takes in place of the part, so that importing it in a browser says
// why that can't work. The names are there because a bundler checks them.
import { refuse } from "../core/server.js";

export const BotcoreError = undefined;
export const StepError = undefined;
export const custom = undefined;
export const hasCode = undefined;
export const run = undefined;

refuse("runtime");
