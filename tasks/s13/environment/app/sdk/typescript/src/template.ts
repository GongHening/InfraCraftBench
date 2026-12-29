// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Chat rendering for client-side estimates (sim-7b chat format).
import { ASSISTANT, BOS, END, SYSTEM, Tokenizer, USER } from "./tokenizer";

export type Message = { role: string; content: string };

const ROLES: Record<string, number> = { system: SYSTEM, user: USER, assistant: ASSISTANT };
export const TEMPLATE = "hy-chat/1";

export function render(tokenizer: Tokenizer, messages: Message[]): number[] {
  const out: number[] = [BOS];
  for (const message of messages) {
    if (!Object.prototype.hasOwnProperty.call(ROLES, message.role)) throw new Error("unsupported role: " + message.role);
    out.push(ROLES[message.role]);
    for (const id of tokenizer.encode(message.content ?? "")) out.push(id);
    out.push(END);
  }
  out.push(ASSISTANT);
  return out;
}

export function countPromptTokens(tokenizer: Tokenizer, messages: Message[], _release?: string): { prompt_tokens: number; template: string } {
  return { prompt_tokens: render(tokenizer, messages).length, template: TEMPLATE };
}
