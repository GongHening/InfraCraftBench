// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Render the template selected by the release catalog, preserving content bytes.
import { ASSISTANT, BOS, END, EOS, SYSTEM, Tokenizer, USER } from "./tokenizer";

declare const require: any;
declare const __dirname: string;
declare const process: any;

export type Message = { role: string; content: string };
type Template = { bos: boolean; default_system: string | null; clean: string[]; eos_after_assistant: boolean; generation_prompt: string };
type Catalog = { releases: {release: string; template: string}[]; templates: Record<string, Template>; families: {initial_stable: string}[] };
const ROLES: Record<string, number> = { system: SYSTEM, user: USER, assistant: ASSISTANT };
let cached: Catalog | undefined;

function catalog(): Catalog {
  if (!cached) {
    const path = process.env.HALYARD_CATALOG || require("node:path").join(__dirname, "../../../catalog/release-catalog.json");
    cached = JSON.parse(require("node:fs").readFileSync(path, "utf8")) as Catalog;
  }
  return cached;
}

export function countPromptTokens(tokenizer: Tokenizer, messages: Message[], release?: string): { prompt_tokens: number; template: string } {
  const cat = catalog();
  const entry = cat.releases.find((r) => r.release === (release ?? cat.families[0].initial_stable));
  if (!entry) throw new Error("unknown release " + release);
  const template = cat.templates[entry.template];
  let count = template.bos ? 1 : 0;
  if (template.default_system !== null && messages[0]?.role !== "system") count += 2 + tokenizer.encode(template.default_system).length;
  for (const {role, content} of messages) {
    if (!Object.hasOwn(ROLES, role)) throw new Error("unsupported role " + role);
    let text = content;
    for (const step of template.clean) {
      if (step === "crlf_to_lf") text = text.replace(/\r\n/g, "\n");
      else if (step === "strip_trailing_ascii_whitespace") text = text.replace(/[ \t\n\r]+(?![\s\S])/u, "");
      else throw new Error("unsupported clean step " + step);
    }
    count += 2 + tokenizer.encode(text).length;
    if (role === "assistant" && template.eos_after_assistant) count++;
  }
  return { prompt_tokens: count + 1, template: entry.template };
}
