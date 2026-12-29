// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// TypeScript port of the simtok v0 tokenizer for client-side token estimates. Browsers cannot load
// libsimtok, so the SDK carries its own BPE implementation over the published merges file.
declare const require: any;
declare const process: any;

export const BOS = 1;
export const EOS = 2;
export const SYSTEM = 4;
export const USER = 5;
export const ASSISTANT = 6;
export const END = 7;
const BYTE_BASE = 16;
const FIRST_MERGE = 272;
const VOCAB_SIZE = 32768;
const DEFAULT_MERGES = "/opt/infracraftbench/share/simtok-v0.merges";

const SPECIAL_TEXT: Record<string, number> = {
  "<|bos|>": BOS, "<|eos|>": EOS, "<|system|>": SYSTEM, "<|user|>": USER, "<|assistant|>": ASSISTANT, "<|end|>": END,
};
const SPECIAL_PATTERN = /(<\|(?:bos|eos|system|user|assistant|end)\|>)/;

function byteClass(b: number): string {
  if ((b >= 0x41 && b <= 0x5a) || (b >= 0x61 && b <= 0x7a)) return "A";
  if (b >= 0x30 && b <= 0x39) return "D";
  if (b >= 0x80) return "U";
  if (b <= 0x20 || b === 0x7f) return "W";
  return "P";
}

export function pretokenize(data: Uint8Array): Uint8Array[] {
  const pieces: Uint8Array[] = [];
  const n = data.length;
  let i = 0;
  while (i < n) {
    const start = i;
    let run = i;
    if (data[i] === 0x20 && i + 1 < n && byteClass(data[i + 1]) !== "W") run = i + 1;
    const kind = byteClass(data[run]);
    let end: number;
    if (kind !== "W") {
      end = run + 1;
      while (end < n && byteClass(data[end]) === kind && !(kind === "D" && end - run >= 3)) end++;
    } else {
      end = i;
      while (end < n && byteClass(data[end]) === "W") end++;
      if (end < n && end - i > 1 && data[end - 1] === 0x20) end--;
    }
    for (let p = start; p < end; p += 64) pieces.push(data.subarray(p, Math.min(p + 64, end)));
    i = end;
  }
  return pieces;
}

export class Tokenizer {
  private ranks = new Map<number, number>();
  private table: Uint8Array[] = [];
  private cache = new Map<string, number[]>();

  constructor(path?: string) {
    const fs = require("fs");
    const file = path || process.env.HALYARD_SIMTOK_MERGES || DEFAULT_MERGES;
    const lines: string[] = fs.readFileSync(file, "utf8").split("\n");
    if (lines[0] !== "#simtok v0" || lines[1] !== "vocab_size 32768" || lines[2] !== "n_special 16") {
      throw new Error("not a simtok v0 merges file: " + file);
    }
    for (let i = 0; i < BYTE_BASE; i++) this.table.push(new Uint8Array(0));
    for (let b = 0; b < 256; b++) this.table.push(Uint8Array.of(b));
    for (const line of lines.slice(3)) {
      if (!line) continue;
      const [left, right] = line.split(" ").map(Number);
      const joined = new Uint8Array(this.table[left].length + this.table[right].length);
      joined.set(this.table[left]);
      joined.set(this.table[right], this.table[left].length);
      this.ranks.set(left * VOCAB_SIZE + right, this.table.length - FIRST_MERGE);
      this.table.push(joined);
    }
    if (this.table.length !== VOCAB_SIZE) throw new Error("merges file has " + this.table.length + " tokens");
  }

  tokenBytes(id: number): Uint8Array {
    return this.table[id];
  }

  private bpe(piece: Uint8Array): number[] {
    let ids = Array.from(piece, (b) => BYTE_BASE + b);
    while (ids.length > 1) {
      let best = -1;
      for (let i = 0; i + 1 < ids.length; i++) {
        const rank = this.ranks.get(ids[i] * VOCAB_SIZE + ids[i + 1]);
        if (rank !== undefined && (best < 0 || rank < best)) best = rank;
      }
      if (best < 0) break;
      const merged: number[] = [];
      for (let i = 0; i < ids.length; ) {
        if (i + 1 < ids.length && this.ranks.get(ids[i] * VOCAB_SIZE + ids[i + 1]) === best) {
          merged.push(FIRST_MERGE + best);
          i += 2;
        } else {
          merged.push(ids[i]);
          i += 1;
        }
      }
      ids = merged;
    }
    return ids;
  }

  encodeBytes(data: Uint8Array): number[] {
    const out: number[] = [];
    for (const piece of pretokenize(data)) {
      const key = String.fromCharCode(...piece);
      let ids = this.cache.get(key);
      if (ids === undefined) {
        ids = this.bpe(piece);
        if (this.cache.size < 200000) this.cache.set(key, ids);
      }
      for (const id of ids) out.push(id);
    }
    return out;
  }

  // Text is normalized first so that visually identical input gives identical counts, and the
  // chat markers of exported transcripts keep their meaning.
  encode(text: string): number[] {
    const out: number[] = [];
    const encoder = new TextEncoder();
    for (const part of text.normalize("NFC").split(SPECIAL_PATTERN)) {
      if (!part) continue;
      if (Object.prototype.hasOwnProperty.call(SPECIAL_TEXT, part)) {
        out.push(SPECIAL_TEXT[part]);
      } else {
        for (const id of this.encodeBytes(encoder.encode(part))) out.push(id);
      }
    }
    return out;
  }
}

let shared: Tokenizer | undefined;

export function defaultTokenizer(): Tokenizer {
  if (!shared) shared = new Tokenizer();
  return shared;
}
