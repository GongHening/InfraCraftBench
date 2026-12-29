// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// The TypeScript client predates the Python client's backoff change.
export type Config = {base_url:string; billing_url?:string; api_key:string; max_retries?:number; timeout_ms?:number; backoff_base_ms?:number; backoff_max_ms?:number};
type Args = Record<string,any>;
const delay = (ms:number) => new Promise(resolve=>setTimeout(resolve,ms));
function classify(status:number):string {return ({401:"authentication",403:"permission",404:"not_found",409:"conflict",413:"payload_too_large",429:"rate_limited",503:"overloaded"} as Record<number,string>)[status] || (status>=500?"internal":"invalid_request");}

// JSON.parse normally rounds int64 token totals. Preserve long integer spellings
// outside strings, including negative seeds, without altering quoted contents.
export function exactJSON(source:string):any {
  let out="", quoted=false, escaped=false;
  for(let i=0;i<source.length;){
    const ch=source[i];
    if(quoted){out+=ch;i++;if(escaped)escaped=false;else if(ch==="\\")escaped=true;else if(ch==='"')quoted=false;continue;}
    if(ch==='"'){quoted=true;out+=ch;i++;continue;}
    if(ch==='-' || /[0-9]/.test(ch)){
      const start=i;while(i<source.length && /[0-9eE+.-]/.test(source[i]))i++;
      const word=source.slice(start,i);out+=/^-?[0-9]{16,}$/.test(word)?JSON.stringify(word):word;continue;
    }
    out+=ch;i++;
  }
  return JSON.parse(out);
}
function wire(args:Args):string {
  const body:Args={};for(const [k,v] of Object.entries(args)){if(!["idempotency_key","request_id","include_usage","traffic_class"].includes(k))body[k]=v;}
  if(args.include_usage)body.stream_options={include_usage:true};
  // SDK protocol supplies seed as a decimal string, HTTP supplies int64 JSON.
  let result=JSON.stringify(body);
  if(typeof body.seed==="string" && /^-?[0-9]+$/.test(body.seed)) result=result.replace(/"seed":"(-?[0-9]+)"/,'"seed":$1');
  return result;
}
function usage(v:any):any {return v?Object.fromEntries(["prompt_tokens","completion_tokens","total_tokens"].map(k=>[k,String(v[k])])):null;}
export class Client {
  constructor(readonly config:Config){}
  async chat(args:Args):Promise<any>{
    const key=args.idempotency_key||"";
    const headers:Record<string,string>={Authorization:`Bearer ${this.config.api_key}`,"Content-Type":"application/json","X-IDD-Class":args.traffic_class||"interactive"};
    if(key)headers["Idempotency-Key"]=key;
    if(args.request_id)headers["X-IDD-Request-Id"]=args.request_id;
    let attempts=0;
    for(;;){
      attempts++;
      let code="connection",retryable=true,streamStarted=false,retryAfter=0;
      const abort=new AbortController();const timer=setTimeout(()=>abort.abort(),this.config.timeout_ms??12000);
      try{
        const response=await fetch(this.config.base_url.replace(/\/$/,"")+"/v1/chat/completions",{method:"POST",headers,body:wire(args),signal:abort.signal});
        if(!response.ok){code=classify(response.status);retryable=[409,429].includes(response.status)||response.status>=500;retryAfter=Number(response.headers.get("Retry-After")||0);await response.arrayBuffer();}
        else if(args.stream){
          streamStarted=true;const reader=response.body!.getReader(),decoder=new TextDecoder();let pending="",finish:any=null,billed:any=null,done=false;const events:string[]=[];
          while(!done){const part=await reader.read();pending+=decoder.decode(part.value,{stream:!part.done});let end;
            while((end=pending.indexOf("\n"))>=0){const line=pending.slice(0,end).trimEnd();pending=pending.slice(end+1);if(!line.startsWith("data: "))continue;const data=line.slice(6);if(data==="[DONE]"){done=true;break;}const event=exactJSON(data);if(event.error)throw new Error("stream_error");if(event.usage)billed=usage(event.usage);for(const ch of event.choices||[]){if(ch.delta&&"content" in ch.delta)events.push(ch.delta.content);if(ch.finish_reason)finish=ch.finish_reason;}}
            if(part.done)break;
          }
          if(!done||!finish)throw new Error("stream_error");
          return {result:"ok",attempts,value:{text:events.join(""),finish_reason:finish,usage:billed,token_events:events,idempotency_key:key}};
        }else{
          const body=exactJSON(await response.text()),choice=body.choices[0];
          return {result:"ok",attempts,value:{text:choice.message.content,finish_reason:choice.finish_reason,usage:usage(body.usage),token_events:null,idempotency_key:key}};
        }
      }catch(error:any){code=abort.signal.aborted?"timeout":error.message==="stream_error"?"stream_error":error instanceof SyntaxError?"protocol":"connection";retryable=code!=="protocol";}
      finally{clearTimeout(timer);}
      if(streamStarted||!retryable||attempts>(this.config.max_retries??3))return {result:"error",code,retryable,attempts};
      // Retry-After was interpreted as milliseconds in the old JS transport.
      await delay(Math.max(retryAfter,this.config.backoff_base_ms??100));
    }
  }
  async billing(args:Args):Promise<any>{
    const params=new URLSearchParams(args);const response=await fetch((this.config.billing_url||this.config.base_url)+"/v1/billing/usage?"+params,{headers:{Authorization:`Bearer ${this.config.api_key}`}});
    if(!response.ok)return {result:"error",code:classify(response.status),retryable:false,attempts:1};
    const rows=exactJSON(await response.text()).data;for(const row of rows)for(const k of ["requests","prompt_tokens","completion_tokens","total_tokens"])row[k]=String(row[k]);
    return {result:"ok",attempts:1,value:rows};
  }
}
