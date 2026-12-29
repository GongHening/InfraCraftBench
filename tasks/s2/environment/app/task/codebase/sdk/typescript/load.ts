// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
declare const require:any;
declare const process:any;
import {Client} from "./client";
const readline=require("node:readline");
let client:Client|undefined;const pending:Promise<void>[]=[];
function output(value:any){process.stdout.write(JSON.stringify(value)+"\n");}
async function invoke(command:any){
  const wait=command.at_epoch_ms-Date.now();if(wait>0)await new Promise(resolve=>setTimeout(resolve,wait));
  const started=Date.now();let result;
  try{result=await client!.chat(command.args);}catch(error:any){result={result:"runtime_error",detail:String(error)};}
  output({id:command.id,started_epoch_ms:started,finished_epoch_ms:Date.now(),sdk_result:result});
}
async function main(){
  for await(const line of readline.createInterface({input:process.stdin,crlfDelay:Infinity})){
    const command=JSON.parse(line);
    if(command.cmd==="connect"){if(client)throw new Error("one client per process");client=new Client(command.config);output({result:"connected"});}
    else if(command.cmd==="submit"){if(!client)throw new Error("connect first");pending.push(invoke(command));}
    else if(command.cmd==="drain"){await Promise.all(pending);output({result:"drained"});return;}
    else throw new Error("unknown load command");
  }
}
main().catch((error:any)=>{process.stderr.write(String(error)+"\n");process.exit(1);});
