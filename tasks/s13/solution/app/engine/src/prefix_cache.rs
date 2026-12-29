// The physical cache and the digest feed are updated together on every insert, eviction and reload.
use std::collections::{HashMap,HashSet};
use std::sync::{Arc,Mutex};
use crate::hash::sha256;

pub const BLOCK:usize=16;
pub type Hash=[u8;32];

pub fn chain_hashes(tokens:&[u32],domain:[&str;5])->Vec<Hash>{
 let mut root=sha256(format!("hyk/2\0{}",domain.join("\0")).as_bytes());
 let mut out=Vec::with_capacity(tokens.len()/BLOCK);
 let mut input=[0u8;32+4*BLOCK];
 for block in tokens.chunks_exact(BLOCK){
  input[..32].copy_from_slice(&root);
  for(bytes,token) in input[32..].chunks_exact_mut(4).zip(block){bytes.copy_from_slice(&token.to_le_bytes())}
  root=sha256(&input);
  out.push(root);
 }
 out
}
pub struct Feed{
 pub incarnation:String,
 pub revision:u64,
 pub hashes:HashSet<Hash>,
}
impl Feed{
 pub fn new()->Self{
  let id=std::fs::read_to_string("/proc/sys/kernel/random/uuid").expect("engine incarnation");
  Self{incarnation:id.trim().into(),revision:0,hashes:HashSet::new()}
 }
}
struct Entry{block:u32,refs:usize,last_used:u64}
pub struct PrefixCache{entries:HashMap<Hash,Entry>, pub capacity:usize, clock:u64,feed:Arc<Mutex<Feed>>}
impl PrefixCache{
 pub fn new(capacity:usize,feed:Arc<Mutex<Feed>>)->Self{Self{entries:HashMap::new(),capacity,clock:0,feed}}
 pub fn len(&self)->usize{self.entries.len()}
 pub fn acquire_prefix(&mut self,hashes:&[Hash])->Vec<(Hash,u32)>{
  self.clock+=1;
  let mut out=Vec::new();
  for h in hashes{
   let Some(e)=self.entries.get_mut(h) else{break};
   e.refs+=1;e.last_used=self.clock;out.push((*h,e.block));
  }
  out
 }
 pub fn insert(&mut self,h:Hash,block:u32)->bool{
  if self.entries.contains_key(&h){return false}
  self.clock+=1;self.entries.insert(h,Entry{block,refs:1,last_used:self.clock});
  let mut feed=self.feed.lock().unwrap();feed.hashes.insert(h);feed.revision+=1;true
 }
 pub fn release(&mut self,h:Hash){
  self.clock+=1;
  if let Some(e)=self.entries.get_mut(&h){e.refs=e.refs.saturating_sub(1);e.last_used=self.clock}
 }
 pub fn evict(&mut self,count:usize)->Vec<u32>{
  if count==0{return Vec::new()}
  let mut idle:Vec<_>=self.entries.iter().filter(|(_,e)|e.refs==0).map(|(h,e)|(e.last_used,*h)).collect();
  idle.sort_unstable();let mut blocks=Vec::new();let mut feed=self.feed.lock().unwrap();
  for (_,h) in idle.into_iter().take(count){blocks.push(self.entries.remove(&h).unwrap().block);feed.hashes.remove(&h);feed.revision+=1}
  blocks
 }
 pub fn evict_to_capacity(&mut self)->Vec<u32>{ self.evict(self.entries.len().saturating_sub(self.capacity)) }
 pub fn clear(&mut self){
  self.entries.clear();let mut feed=self.feed.lock().unwrap();feed.hashes.clear();feed.revision+=1;
 }
}
#[cfg(test)]
mod tests{
 use super::*;
 #[test]fn domain_and_full_prefix(){
  let tokens:Vec<_>=(0..40).collect();let d=["r","a","t","v","s"];
  let a=chain_hashes(&tokens,d);
  assert_eq!(a.len(),2);assert_eq!(a,chain_hashes(&tokens[..32],d));
  assert_ne!(a,chain_hashes(&tokens,["r","a","t","v","another"]));
 }
 #[test]fn eviction_and_reload(){
  let feed=Arc::new(Mutex::new(Feed::new()));let mut cache=PrefixCache::new(1,feed.clone());
  cache.insert([1;32],10);cache.insert([2;32],20);cache.release([1;32]);
  assert_eq!(cache.evict_to_capacity(),vec![10]);assert_eq!(feed.lock().unwrap().hashes.len(),1);
  assert_eq!(cache.acquire_prefix(&[[2;32],[3;32]]),vec![([2;32],20)]);
  cache.clear();assert!(cache.acquire_prefix(&[[2;32]]).is_empty());assert!(feed.lock().unwrap().hashes.is_empty());
 }
}
