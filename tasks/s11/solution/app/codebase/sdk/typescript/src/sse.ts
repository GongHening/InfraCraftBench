export const DONE = "[DONE]";
export type Payload = Record<string, any>;

export function parsePayload(text: string): Payload {
  // Node 22 supplies the original number lexeme to a JSON.parse reviver.
  return JSON.parse(text, (key: string, value: any, context?: {source: string}) => {
    if (typeof value === "number" && ["prompt_tokens", "completion_tokens", "total_tokens"].includes(key)) {
      if (!context?.source || !/^\d+$/.test(context.source)) throw new Error("invalid token count");
      return context.source;
    }
    return value;
  });
}

export class SSEParser {
  private line = "";
  private data: string[] = [];
  private afterCR = false;

  push(text: string): Array<Payload | typeof DONE> {
    const out: Array<Payload | typeof DONE> = [];
    for (const c of text) {
      if (this.afterCR && c === "\n") {
        this.afterCR = false;
        continue;
      }
      this.afterCR = c === "\r";
      if (c !== "\n" && c !== "\r") {
        this.line += c;
        continue;
      }
      if (!this.line && this.data.length) {
        const payload = this.data.join("\n");
        this.data = [];
        out.push(payload === DONE ? DONE : parsePayload(payload));
      } else if (this.line === "data" || this.line.startsWith("data:")) {
        this.data.push(this.line.slice(5).replace(/^ /, ""));
      }
      this.line = "";
    }
    return out;
  }
}
