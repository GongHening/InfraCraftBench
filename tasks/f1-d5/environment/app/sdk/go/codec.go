// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
 "encoding/binary"
 "errors"
 "io"
)

const MaxFrame = 2097152

type Header struct { Magic uint16; Version, Opcode byte; Flags uint16; RequestID uint64 }
type WireFrame struct { Header Header; Body []byte }

// ReadWire handles short TCP reads without narrowing unsigned 64-bit IDs.
func ReadWire(r io.Reader) (WireFrame,error) {
 var n [4]byte
 if _,e:=io.ReadFull(r,n[:]);e!=nil{return WireFrame{},e}
 size:=binary.BigEndian.Uint32(n[:]); if size<14 || size>MaxFrame{return WireFrame{},errors.New("invalid frame length")}
 b:=make([]byte,size);if _,e:=io.ReadFull(r,b);e!=nil{return WireFrame{},e}
 h:=Header{binary.BigEndian.Uint16(b),b[2],b[3],binary.BigEndian.Uint16(b[4:]),binary.BigEndian.Uint64(b[6:])}
 return WireFrame{h,b[14:]},nil
}
func EncodeWire(f WireFrame) ([]byte,error) {
 n:=14+len(f.Body);if n>MaxFrame{return nil,errors.New("frame too large")}
 b:=make([]byte,4+n);binary.BigEndian.PutUint32(b,uint32(n));binary.BigEndian.PutUint16(b[4:],f.Header.Magic)
 b[6]=f.Header.Version;b[7]=f.Header.Opcode;binary.BigEndian.PutUint16(b[8:],f.Header.Flags);binary.BigEndian.PutUint64(b[10:],f.Header.RequestID);copy(b[18:],f.Body);return b,nil
}
func PutBytes(v []byte) []byte {b:=make([]byte,4+len(v));binary.BigEndian.PutUint32(b,uint32(len(v)));copy(b[4:],v);return b}
func TakeBytes(b []byte,offset *int) ([]byte,error) {
 if *offset<0 || *offset+4>len(b){return nil,io.ErrUnexpectedEOF};n:=int(binary.BigEndian.Uint32(b[*offset:]));*offset+=4
 if n>len(b)-*offset{return nil,io.ErrUnexpectedEOF};v:=append([]byte(nil),b[*offset:*offset+n]...);*offset+=n;return v,nil
}
