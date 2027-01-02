// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package sdk_test

import (
	"encoding/binary"
	"encoding/json"
	"net"
	"testing"

	sdk "infracraftbench.local/f1d5sdk"
)

// Exercise only the public package from an independent Go caller.
func TestClientRoundTrip(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		c, err := listener.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		for _, op := range []byte{1, 17, 16} {
			f, err := sdk.ReadWire(c)
			if err != nil || f.Header.Opcode != op {
				return
			}
			response := []byte{0, 0}
			if op == 1 {
				response = binary.BigEndian.AppendUint64(append(response, 1), 31)
				response = binary.BigEndian.AppendUint32(response, sdk.MaxFrame)
				response = append(response, sdk.PutBytes(nil)...)
			} else {
				response = binary.BigEndian.AppendUint64(response, 1)
				if op == 16 {
					response = append(response, sdk.PutBytes([]byte("b"))...)
				}
			}
			f.Header.Opcode |= 0x80
			f.Body = response
			buf, _ := sdk.EncodeWire(f)
			if _, err = c.Write(buf); err != nil {
				return
			}
		}
	}()
	var endpoints sdk.Endpoints
	endpoints.Services.KV = []string{listener.Addr().String()}
	c, err := sdk.NewClient(endpoints, sdk.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	args := map[string]json.RawMessage{"key": json.RawMessage(`"YQ=="`), "value": json.RawMessage(`"Yg=="`)}
	for _, op := range []string{"put", "get"} {
		if op == "get" {
			delete(args, "value")
		}
		reply, err := c.Operation(sdk.Command{Operation: op, Args: args})
		if err != nil || reply["result"] != "ok" {
			t.Fatalf("%s response %v error %v", op, reply, err)
		}
		raw, _ := json.Marshal(reply["value"])
		var fields map[string]string
		if json.Unmarshal(raw, &fields) != nil || fields["version"] != "1" || op == "get" && fields["value"] != "Yg==" {
			t.Fatal(string(raw))
		}
	}
}
