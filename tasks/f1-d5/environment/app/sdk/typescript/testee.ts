// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import {readSync,writeSync} from 'node:fs';
import {MAX_FRAME} from './codec';
function exact(n:number):Uint8Array {const b=new Uint8Array(n);let k=0;while(k<n){const m=readSync(0,b,k,n-k,null);if(!m)throw new Error('eof');k+=m;}return b;}
function writeAll(b:Uint8Array):void {let k=0;while(k<b.length)k+=writeSync(1,b.subarray(k));}
function send(o:unknown):void {const b=new TextEncoder().encode(JSON.stringify(o)),n=new Uint8Array(4);new DataView(n.buffer).setUint32(0,b.length);writeAll(n);writeAll(b);}
while(true){let c:any;try{const h=exact(4),n=new DataView(h.buffer).getUint32(0);if(n>MAX_FRAME)throw new Error('size');c=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(exact(n)));}catch{break;}
 if(c.cmd==='hello')send({lang:'typescript',sdk_version:'0.0.0-starter',optional_features:[]});
 else if(c.cmd==='close'||c.cmd==='bye')send({result:'ok'});
 else send({id:c.id,result:'runtime_error',detail:'Implement native SDK operations and routing; codec.ts provides byte and BigInt support.'});
 if(c.cmd==='bye')break;
}
