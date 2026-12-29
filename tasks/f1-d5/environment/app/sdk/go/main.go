// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main
import("encoding/binary";"encoding/json";"flag";"io";"os";"fmt")
func send(v any) error {b,e:=json.Marshal(v);if e!=nil{return e};var n [4]byte;binary.BigEndian.PutUint32(n[:],uint32(len(b)));if _,e=os.Stdout.Write(n[:]);e!=nil{return e};_,e=os.Stdout.Write(b);return e}
func main(){
 endpoints:=flag.String("endpoints","","deployment endpoint file");flag.Parse();if *endpoints==""{fmt.Fprintln(os.Stderr,"--endpoints required");os.Exit(2)}
 for {var n [4]byte;if _,e:=io.ReadFull(os.Stdin,n[:]);e!=nil{return};size:=binary.BigEndian.Uint32(n[:]);if size>MaxFrame{os.Exit(2)};b:=make([]byte,size);if _,e:=io.ReadFull(os.Stdin,b);e!=nil{return}
 var c map[string]json.RawMessage;if e:=json.Unmarshal(b,&c);e!=nil{os.Exit(2)};var cmd string;_ =json.Unmarshal(c["cmd"],&cmd)
 out:=map[string]any{"result":"runtime_error","detail":"Implement native SDK routing, operations and retries; codec.go provides binary support."};if id,ok:=c["id"];ok{out["id"]=id}
 if cmd=="hello" {out=map[string]any{"lang":"go","sdk_version":"0.0.0-starter","optional_features":[]string{}}}
 if cmd=="close" || cmd=="bye" {out=map[string]any{"result":"ok"}}
 if e:=send(out);e!=nil{return};if cmd=="bye"{return}
 }
}
