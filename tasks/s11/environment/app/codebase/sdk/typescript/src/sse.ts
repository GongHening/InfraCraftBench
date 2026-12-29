// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Server-sent events of a chat completion stream.

export const DONE = "[DONE]";

export type Payload = Record<string, any>;

export class SSEParser {
  private buffer = "";

  // Feeds decoded text; returns the payloads of the events completed by it (DONE for the end marker).
  push(text: string): Array<Payload | typeof DONE> {
    this.buffer += text;
    const out: Array<Payload | typeof DONE> = [];
    let index = this.buffer.indexOf("\n\n");
    while (index >= 0) {
      const block = this.buffer.slice(0, index);
      this.buffer = this.buffer.slice(index + 2);
      for (const line of block.split("\n")) {
        const payload = line.startsWith("data: ") ? line.slice(6) : line.trim();
        if (!payload) {
          continue;
        }
        if (payload === DONE) {
          out.push(DONE);
          continue;
        }
        out.push(JSON.parse(payload) as Payload);
      }
      index = this.buffer.indexOf("\n\n");
    }
    return out;
  }
}
