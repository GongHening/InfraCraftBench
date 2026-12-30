// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"strconv"
	"testing"
)

const testKey = "kv/6b" // the storage key of "k"

func written(version uint64, digest string) Header {
	return Header{Key: testKey, Version: version, SessionKey: "session/" + digest + "/1", Digest: digest,
		Response: Response{Status: "ok", Definite: true, Version: strconv.FormatUint(version, 10)}}
}

func TestInterruptedMutationLosesItsVersionForGood(t *testing.T) {
	acknowledged, interrupted := written(3, "third"), written(4, "fourth")
	head := acknowledged
	head.Fence = 2 // this gateway has not seen the interrupted record
	rival := head.next(Request{Op: "put", Key: "aw==", Value: "dg==", Session: "r", Sequence: "1"}, testKey, "session/r/1", 2)
	if rival.Version != 4 || rival.compare(interrupted) <= 0 {
		t.Fatal("the interrupted record would replace its rival", rival.Header)
	}
	later := rival.next(Request{Op: "delete", Key: "aw==", Value: "dg==", Session: "r", Sequence: "2"}, testKey, "session/r/2", 3)
	if later.Version != 5 || !later.Deleted || later.Value != "" {
		t.Fatal("wrong tombstone", later)
	}
	for _, current := range []Header{rival.Header, later.Header} {
		if !current.includes(acknowledged.receipt()) || !current.includes(rival.receipt()) {
			t.Fatal("an acknowledged mutation is missing in", current)
		}
		if current.includes(interrupted.receipt()) {
			t.Fatal("the interrupted mutation has come back in", current)
		}
	}
}

func TestInterruptedMutationKeepsItsVersionWhenAdopted(t *testing.T) {
	interrupted := written(4, "fourth")
	adopted := interrupted
	adopted.Fence = 2
	if adopted.compare(interrupted) <= 0 || adopted.receipt() != interrupted.receipt() {
		t.Fatal("writing a record again has changed its origin", adopted)
	}
	next := adopted.next(Request{Op: "put", Key: "aw==", Session: "n", Sequence: "1"}, testKey, "session/n/1", 2)
	if !next.includes(interrupted.receipt()) {
		t.Fatal("the adopted mutation is missing in", next.Header)
	}
}

func TestLimitsOfRequests(t *testing.T) {
	good := Request{Op: "put", Key: "aw==", Value: "dg==", Session: "s", Sequence: "18446744073709551615", ExpectedVersion: "0"}
	if key, token, err := validate(good); err != nil || key != testKey || token != "session/s/18446744073709551615" {
		t.Fatal(key, token, err)
	}
	for name, change := range map[string]func(*Request){
		"operation":        func(q *Request) { q.Op = "copy" },
		"empty key":        func(q *Request) { q.Key = "" },
		"line break":       func(q *Request) { q.Value = "dg=\n=" },
		"loose padding":    func(q *Request) { q.Value = "dh==" },
		"no session":       func(q *Request) { q.Session = "" },
		"slash":            func(q *Request) { q.Session = "a/b" },
		"sequence zero":    func(q *Request) { q.Sequence = "0" },
		"sequence too big": func(q *Request) { q.Sequence = "18446744073709551616" },
		"leading zero":     func(q *Request) { q.ExpectedVersion = "01" },
	} {
		bad := good
		change(&bad)
		if _, _, err := validate(bad); err == nil {
			t.Error("accepted:", name)
		}
	}
}
