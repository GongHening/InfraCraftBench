// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/** Protocol primitives: byte buffers are never implicitly decoded as text. */
export const MAX_FRAME = 2097152;
export type Header = {magic:number; version:number; opcode:number; flags:number; requestId:bigint};
export function encodeFrame(h:Header,body:Uint8Array):Uint8Array {
 const n=14+body.length; if(n>MAX_FRAME)throw new Error('frame too large');
 const out=new Uint8Array(n+4),v=new DataView(out.buffer);
 v.setUint32(0,n);v.setUint16(4,h.magic);v.setUint8(6,h.version);v.setUint8(7,h.opcode);v.setUint16(8,h.flags);v.setBigUint64(10,h.requestId);out.set(body,18);return out;
}
export function decodeFrame(b:Uint8Array):{header:Header;body:Uint8Array} {
 const v=new DataView(b.buffer,b.byteOffset,b.byteLength);if(b.length<18)throw new Error('short frame');
 const n=v.getUint32(0);if(n+4!==b.length||n>MAX_FRAME)throw new Error('length mismatch');
 return {header:{magic:v.getUint16(4),version:v.getUint8(6),opcode:v.getUint8(7),flags:v.getUint16(8),requestId:v.getBigUint64(10)},body:b.slice(18)};
}
export function encodeBytes(b:Uint8Array):Uint8Array {const x=new Uint8Array(4+b.length);new DataView(x.buffer).setUint32(0,b.length);x.set(b,4);return x;}
export function uint64(s:string):bigint {if(!/^(0|[1-9][0-9]*)$/.test(s))throw new Error('noncanonical uint64');const n=BigInt(s);if(n>18446744073709551615n)throw new Error('uint64 overflow');return n;}
