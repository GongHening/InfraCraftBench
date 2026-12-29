// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Dependency-free JSON for the private engine transport. Numbers keep their source
//! spelling so signed 64-bit seeds are never routed through an f64.
use std::collections::BTreeMap;
#[derive(Clone,Debug)]
pub enum Value { Null, Bool(bool), Num(String), Str(String), Arr(Vec<Value>), Obj(BTreeMap<String,Value>) }
impl Value {
    pub fn get(&self,k:&str)->&Value { if let Self::Obj(m)=self {m.get(k).unwrap_or(&Value::Null)} else {&Value::Null} }
    pub fn text(&self)->&str { match self {Self::Str(s)|Self::Num(s)=>s,_=>""} }
    pub fn number(&self,default:f64)->f64 { self.text().parse().unwrap_or(default) }
    pub fn array(&self)->&[Value] { if let Self::Arr(a)=self {a} else {&[]} }
}
pub fn quote(s:&str)->String {
    let mut out=String::from("\"");
    for c in s.chars() { match c {'"'=>out.push_str("\\\""),'\\'=>out.push_str("\\\\"),'\n'=>out.push_str("\\n"),'\r'=>out.push_str("\\r"),'\t'=>out.push_str("\\t"),c if (c as u32)<32=>out.push_str(&format!("\\u{:04x}",c as u32)),c=>out.push(c)} }
    out.push('"'); out
}
struct Parser<'a> { b:&'a [u8], at:usize, depth:usize }
impl<'a> Parser<'a> {
    fn white(&mut self) {while self.at<self.b.len() && self.b[self.at].is_ascii_whitespace(){self.at+=1}}
    fn byte(&mut self)->Result<u8,String>{let c=*self.b.get(self.at).ok_or("EOF")?;self.at+=1;Ok(c)}
    fn hex(&mut self)->Result<u32,String>{let mut n=0;for _ in 0..4 {n=n*16+(self.byte()? as char).to_digit(16).ok_or("hex")?;}Ok(n)}
    fn string(&mut self)->Result<String,String>{
        if self.byte()!=Ok(b'"'){return Err("string".into())}
        let mut out=Vec::new();
        loop {let c=self.byte()?;match c {
            b'"'=>return String::from_utf8(out).map_err(|_|"UTF-8".into()),
            b'\\'=>match self.byte()? {
                b'"'=>out.push(b'"'),b'\\'=>out.push(b'\\'),b'/'=>out.push(b'/'),b'n'=>out.push(b'\n'),b'r'=>out.push(b'\r'),b't'=>out.push(b'\t'),b'b'=>out.push(8),b'f'=>out.push(12),
                b'u'=>{let mut n=self.hex()?;if (0xd800..=0xdbff).contains(&n){if self.byte()!=Ok(b'\\')||self.byte()!=Ok(b'u'){return Err("surrogate".into())}let low=self.hex()?;if !(0xdc00..=0xdfff).contains(&low){return Err("surrogate".into())}n=0x10000+((n-0xd800)<<10)+(low-0xdc00)}let ch=char::from_u32(n).ok_or("unicode")?;let mut buf=[0;4];out.extend(ch.encode_utf8(&mut buf).as_bytes());},
                _=>return Err("escape".into())},
            0..=31=>return Err("control".into()), _=>out.push(c)
        }}
    }
    fn value(&mut self)->Result<Value,String>{
        self.white();self.depth+=1;if self.depth>64{return Err("depth".into())}
        let result=match self.b.get(self.at).copied().ok_or("EOF")? {
            b'"'=>Value::Str(self.string()?),
            b'{'=>{self.at+=1;let mut m=BTreeMap::new();self.white();if self.b.get(self.at)==Some(&b'}'){self.at+=1;}else{loop{self.white();let k=self.string()?;self.white();if self.byte()?!=b':'{return Err("colon".into())}if m.insert(k,self.value()?).is_some(){return Err("duplicate key".into())}self.white();match self.byte()?{b'}'=>break,b','=>(),_=>return Err("object".into())}}}Value::Obj(m)},
            b'['=>{self.at+=1;let mut a=Vec::new();self.white();if self.b.get(self.at)==Some(&b']'){self.at+=1;}else{loop{a.push(self.value()?);self.white();match self.byte()?{b']'=>break,b','=>(),_=>return Err("array".into())}}}Value::Arr(a)},
            b't'=>{self.literal(b"true")?;Value::Bool(true)},b'f'=>{self.literal(b"false")?;Value::Bool(false)},b'n'=>{self.literal(b"null")?;Value::Null},
            _=>{let start=self.at;while self.at<self.b.len()&&b"-+0123456789.eE".contains(&self.b[self.at]){self.at+=1}let s=std::str::from_utf8(&self.b[start..self.at]).map_err(|_|"number")?;if s.is_empty()||s.parse::<f64>().is_err(){return Err("number".into())}Value::Num(s.to_string())}
        };self.depth-=1;Ok(result)
    }
    fn literal(&mut self,s:&[u8])->Result<(),String>{for c in s{if self.byte()?!=*c{return Err("literal".into())}}Ok(())}
}
pub fn parse(bytes:&[u8])->Result<Value,String>{let mut p=Parser{b:bytes,at:0,depth:0};let v=p.value()?;p.white();if p.at!=bytes.len(){return Err("trailing data".into())}Ok(v)}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn preserves_seed() {assert_eq!(parse(br#"{"seed":9223372036854775807}"#).unwrap().get("seed").text(),"9223372036854775807");}
    #[test] fn unicode_escape() {assert_eq!(parse(br#""\ud83d\ude80""#).unwrap().text(),"🚀");}
    #[test] fn rejects_duplicate() {assert!(parse(br#"{"x":1,"x":2}"#).is_err());}
}
