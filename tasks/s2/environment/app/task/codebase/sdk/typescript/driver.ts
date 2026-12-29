// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
declare const require:any;
declare const process:any;
declare const Buffer:any;
import {Client} from "./client";
let input=Buffer.alloc(0),client:Client|undefined;
async function run(command:any):Promise<any>{
  if(command.cmd==="hello")return {lang:"typescript",sdk_version:"cinder-0.8",optional_features:["billing_usage"]};
  if(command.cmd==="connect"){client=new Client(command.config);return {result:"ok"};}
  if(command.cmd==="close"){client=undefined;return {result:"ok"};}
  if(command.cmd==="bye")process.exit(0);
  if(command.cmd!=="op")return {result:"runtime_error",detail:"unknown command"};
  try{return {id:command.id,...await (command.op==="usage"?client!.billing(command.args):client!.chat(command.args))};}
  catch(error:any){return {id:command.id,result:"runtime_error",detail:String(error)};}
}
async function main(){
  for await (const piece of process.stdin){
    input=Buffer.concat([input,piece]);
    while(input.length>=4){const length=input.readUInt32BE(0);if(length>1048576)throw new Error("frame too large");if(input.length<length+4)break;
      const command=JSON.parse(input.subarray(4,length+4).toString("utf8"));input=input.subarray(length+4);const result=await run(command);
      const bytes=Buffer.from(JSON.stringify(result)),header=Buffer.alloc(4);header.writeUInt32BE(bytes.length);process.stdout.write(Buffer.concat([header,bytes]));
    }
  }
}
main().catch((error:any)=>{process.stderr.write(String(error)+"\n");process.exit(1);});
