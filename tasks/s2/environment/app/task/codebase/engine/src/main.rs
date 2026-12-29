// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
mod json;
use json::{Value,quote};
use std::{env, ffi::{CString,c_char,c_void}, io::{BufRead,BufReader,Read,Write}, net::{TcpListener,TcpStream}, ptr,
    sync::{Arc,atomic::{AtomicUsize,Ordering},mpsc::{self,Sender,Receiver}}, thread, time::Duration};
#[repr(C)]
struct Entry {seq:*mut c_void,input:*const u32,ninput:u32,position:u32,flags:u32}
extern "C" {
    fn cb_open(socket:*const c_char,path:*const c_char,version:*const c_char)->*mut c_void;
    fn cb_limit(e:*mut c_void,which:u32)->u32;
    fn cb_definite(status:i32)->i32;
    fn cb_tokenize(e:*mut c_void,roles:*const *const c_char,contents:*const *const c_char,n:usize,out:*mut u32,cap:usize,len:*mut usize)->i32;
    fn cb_begin(e:*mut c_void,tag:*const c_char,tokens:u32,temp:f32,top_p:f32,seed:u64,out:*mut *mut c_void)->i32;
    fn cb_step(e:*mut c_void,items:*const Entry,n:u32,tokens:*mut u32)->i32;
    fn cb_text(seq:*mut c_void,token:u32,finish:i32,out:*mut u8,cap:usize)->usize;
    fn cb_end(e:*mut c_void,seq:*mut c_void);
}
struct Job {body:Value,tag:String,reply:Sender<String>}
struct Running {job:Job,handle:*mut c_void,prompt:Vec<u32>,position:usize,count:u32,max:u32,last:u32}
fn c(s:&str)->CString {CString::new(s).expect("NUL rejected at transport")}
fn error(code:i32)->String {format!("{{\"kind\":\"error\",\"status\":503,\"definite\":{},\"code\":{}}}",unsafe{cb_definite(code)}==1,code)}

fn scheduler(rx:Receiver<Job>,queued:Arc<AtomicUsize>,ready:Sender<Result<(),String>>) {
    let socket=c(&env::var("S2_DEVICE_SOCKET").expect("S2_DEVICE_SOCKET"));
    let weights=c(&env::var("S2_WEIGHTS").expect("S2_WEIGHTS"));
    let release=env::var("S2_RELEASE").unwrap_or("v1".into());
    let engine=unsafe{cb_open(socket.as_ptr(),weights.as_ptr(),c(&release).as_ptr())};
    if engine.is_null(){let _=ready.send(Err("SimAccel initialization failed".into()));return}
    let capacity=unsafe{cb_limit(engine,0)}.min(8) as usize;
    let chunk=(unsafe{cb_limit(engine,1)} as usize/capacity).min(256).max(1);
    let context=unsafe{cb_limit(engine,2)} as usize;
    let eos=unsafe{cb_limit(engine,3)};
    let _=ready.send(Ok(()));
    let mut active:Vec<Running>=Vec::new();
    loop {
        while active.len()<capacity {
            let job=if active.is_empty(){match rx.recv(){Ok(j)=>j,Err(_)=>return}}else{match rx.try_recv(){Ok(j)=>j,Err(_)=>break}};
            queued.fetch_sub(1,Ordering::Relaxed);
            let mut roles=Vec::new();let mut contents=Vec::new();
            for m in job.body.get("messages").array(){roles.push(c(m.get("role").text()));contents.push(c(m.get("content").text()));}
            let rp:Vec<_>=roles.iter().map(|s|s.as_ptr()).collect();let cp:Vec<_>=contents.iter().map(|s|s.as_ptr()).collect();
            let mut prompt=vec![0u32;context];let mut plen=0;
            let rc=unsafe{cb_tokenize(engine,rp.as_ptr(),cp.as_ptr(),rp.len(),prompt.as_mut_ptr(),prompt.len(),&mut plen)};
            let max=job.body.get("max_tokens").number(64.0) as u32;
            if rc!=0||plen==0||plen+max as usize>context {let _=job.reply.send("{\"kind\":\"error\",\"status\":400,\"definite\":true,\"code\":1}".into());continue}
            prompt.truncate(plen);
            let mut handle=ptr::null_mut();let tag=c(&job.tag);
            let seed=job.body.get("seed").text().parse::<i64>().unwrap_or(0) as u64;
            let rc=unsafe{cb_begin(engine,tag.as_ptr(),(plen+max as usize) as u32,job.body.get("temperature").number(0.0) as f32,job.body.get("top_p").number(1.0) as f32,seed,&mut handle)};
            if rc!=0 {let _=job.reply.send(error(rc));continue}
            let _=job.reply.send(format!("{{\"kind\":\"start\",\"prompt_tokens\":{},\"release\":{}}}",plen,quote(&release)));
            active.push(Running{job,handle,prompt,position:0,count:0,max,last:0});
        }
        let entries:Vec<Entry>=active.iter().map(|a| {
            let prefill=a.position<a.prompt.len();let n=if prefill{chunk.min(a.prompt.len()-a.position)}else{1};
            Entry{seq:a.handle,input:if prefill{a.prompt[a.position..].as_ptr()}else{&a.last},ninput:n as u32,position:a.position as u32,
                flags:if prefill{1|if a.position+n<a.prompt.len(){2}else{0}}else{0}}
        }).collect();
        let mut output=vec![0u32;active.len()];let rc=unsafe{cb_step(engine,entries.as_ptr(),entries.len() as u32,output.as_mut_ptr())};
        if rc!=0 {for a in active.drain(..){let _=a.job.reply.send(error(rc));unsafe{cb_end(engine,a.handle)}}continue}
        let mut done=Vec::new();
        for i in 0..active.len() {
            let a=&mut active[i];a.position+=entries[i].ninput as usize;
            if entries[i].flags&2!=0{continue}
            a.count+=1;a.last=output[i];let finished=a.last==eos||a.count==a.max;
            let mut bytes=vec![0u8;65536];let len=unsafe{cb_text(a.handle,a.last,finished as i32,bytes.as_mut_ptr(),bytes.len())};
            if len>bytes.len(){let _=a.job.reply.send(error(103));done.push(i);continue}
            let text=String::from_utf8_lossy(&bytes[..len]);
            // Old worker policy: the queue owns an accepted request even after its HTTP
            // receiver disappears. No deadline/cancellation check occurs at this boundary.
            let _=a.job.reply.send(format!("{{\"kind\":\"token\",\"token_id\":{},\"index\":{},\"content\":{}}}",a.last,a.count-1,quote(&text)));
            if finished {let reason=if a.last==eos{"stop"}else{"length"};let _=a.job.reply.send(format!("{{\"kind\":\"done\",\"prompt_tokens\":{},\"completion_tokens\":{},\"finish_reason\":{}}}",a.prompt.len(),a.count,quote(reason)));done.push(i)}
        }
        for i in done.into_iter().rev(){let a=active.remove(i);unsafe{cb_end(engine,a.handle)}}
    }
}
fn serve(mut stream:TcpStream,tx:Sender<Job>,queued:Arc<AtomicUsize>)->std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut reader=BufReader::new(stream.try_clone()?);let mut line=String::new();reader.read_line(&mut line)?;
    let first=line.clone();let mut length=0usize;let mut tag=String::new();
    loop{line.clear();reader.read_line(&mut line)?;if line=="\r\n"||line.is_empty(){break}if let Some((k,v))=line.split_once(':'){match k.to_ascii_lowercase().as_str(){"content-length"=>length=v.trim().parse().unwrap_or(0),"x-idd-request-id"=>tag=v.trim().into(),_=>()}}}
    if first.starts_with("GET /healthz "){return stream.write_all(b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok")}
    if first.starts_with("GET /metrics "){let body=format!("s2_engine_queued {}\n",queued.load(Ordering::Relaxed));return write!(stream,"HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n{}",body.len(),body)}
    if !first.starts_with("POST /generate ")||length==0||length>1048576||tag.is_empty()||tag.len()>64{return stream.write_all(b"HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n")}
    let mut body=vec![0;length];reader.read_exact(&mut body)?;
    let value=match json::parse(&body){Ok(v)=>v,Err(_)=>return stream.write_all(b"HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n")};
    if value.get("messages").array().iter().any(|m|m.get("role").text().contains('\0')||m.get("content").text().contains('\0')){return stream.write_all(b"HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n")}
    let (reply,events)=mpsc::channel();queued.fetch_add(1,Ordering::Relaxed);
    tx.send(Job{body:value,tag,reply}).map_err(|_|std::io::Error::other("worker stopped"))?;
    let first=events.recv().map_err(|_|std::io::Error::other("worker stopped"))?;
    if first.contains("\"kind\":\"error\""){return write!(stream,"HTTP/1.0 503 Unavailable\r\nRetry-After: 1\r\nContent-Length: {}\r\n\r\n{}",first.len(),first)}
    stream.write_all(b"HTTP/1.0 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n")?;
    writeln!(stream,"{}",first)?;stream.flush()?;
    for event in events{writeln!(stream,"{}",event)?;stream.flush()?;if event.contains("\"kind\":\"done\"")||event.contains("\"kind\":\"error\""){break}}
    Ok(())
}
fn main(){
    let (tx,rx)=mpsc::channel();let queued=Arc::new(AtomicUsize::new(0));let q=queued.clone();let (ready,wait)=mpsc::channel();
    thread::spawn(move||scheduler(rx,q,ready));wait.recv().expect("worker initialization").expect("device unavailable");
    let bind=env::var("S2_LISTEN").unwrap_or("0.0.0.0:8100".into());
    for socket in TcpListener::bind(bind).expect("engine listener").incoming(){match socket{Ok(s)=>{let t=tx.clone();let q=queued.clone();thread::spawn(move||{if let Err(e)=serve(s,t,q){eprintln!("engine HTTP: {e}")}});},Err(e)=>eprintln!("accept: {e}")}}
}
