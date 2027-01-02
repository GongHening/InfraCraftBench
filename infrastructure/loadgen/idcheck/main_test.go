package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func checkHistory(t *testing.T, history string, want porcupine.CheckResult) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "history.jsonl")
	if err := os.WriteFile(path, []byte(history), 0600); err != nil {
		t.Fatal(err)
	}
	ops, _, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	prepared, _ := prepare(ops)
	model := kvModel()
	for name, test := range map[string][]porcupine.Operation{"raw": ops, "prepared": prepared} {
		if got := porcupine.CheckOperationsTimeout(model.ToModel(), test, time.Second); got != want {
			t.Errorf("%s history: got %s, want %s", name, got, want)
		}
	}
}

func TestIndeterminateRecreation(t *testing.T) {
	const prefix = `{"time":1,"process":1,"type":"invoke","f":"put","key":"k","value":{"v":10}}
{"time":2,"process":1,"type":"ok","f":"put","key":"k","value":{"status":"OK","version":1}}
{"time":3,"process":1,"type":"invoke","f":"del","key":"k"}
{"time":4,"process":1,"type":"ok","f":"del","key":"k","value":{"status":"OK","version":2}}
{"time":5,"process":2,"type":"invoke","f":"put","key":"k","value":{"v":11}}
`
	const observed = `{"time":%d,"process":3,"type":"invoke","f":"get","key":"k"}
{"time":%d,"process":3,"type":"ok","f":"get","key":"k","value":{"status":"OK","v":11,"version":%d}}
{"time":90000000000,"process":4,"type":"invoke","f":"get","key":"k"}
{"time":90000000001,"process":4,"type":"ok","f":"get","key":"k","value":{"status":"OK","v":11,"version":%d}}
`
	for _, lost := range []string{"", "{\"time\":6,\"process\":2,\"type\":\"info\",\"f\":\"put\",\"key\":\"k\"}\n"} {
		for _, test := range []struct {
			when, version int64
			want          porcupine.CheckResult
		}{
			{2e9, 1, porcupine.Illegal},
			{2e9, 3, porcupine.Ok},
			{reclaimNs + 2, 1, porcupine.Illegal},
			{reclaimNs + 2, 3, porcupine.Ok},
			{reclaimNs + 3, 1, porcupine.Ok},
			{reclaimNs + 3, 3, porcupine.Ok},
			{reclaimNs + 4, 2, porcupine.Illegal},
			{75e9, 1, porcupine.Ok},
			{75e9, 3, porcupine.Ok},
		} {
			checkHistory(t, prefix+lost+fmt.Sprintf(observed, test.when-1, test.when, test.version, test.version), test.want)
		}
	}
}

func TestHistoryValuePrecision(t *testing.T) {
	const history = `{"time":1,"process":1,"type":"invoke","f":"put","key":"k","value":{"v":18446744073709551614}}
{"time":2,"process":1,"type":"ok","f":"put","key":"k","value":{"status":"OK","version":1}}
{"time":3,"process":1,"type":"invoke","f":"get","key":"k"}
{"time":4,"process":1,"type":"ok","f":"get","key":"k","value":{"status":"OK","version":1,"v":%s}}
`
	checkHistory(t, fmt.Sprintf(history, "18446744073709551614"), porcupine.Ok)
	checkHistory(t, fmt.Sprintf(history, "18446744073709551615"), porcupine.Illegal)
}

func TestSessionRejectionCannotExplainRead(t *testing.T) {
	const history = `{"time":1,"process":1,"type":"invoke","f":"put","key":"k","value":{"v":10,"seq":1}}
{"time":2,"process":1,"type":"%s","f":"put","key":"k","error":"%s"}
{"time":3,"process":2,"type":"invoke","f":"get","key":"k"}
{"time":4,"process":2,"type":"ok","f":"get","key":"k","value":{"status":"OK","version":1,"v":10}}
`
	checkHistory(t, fmt.Sprintf(history, "fail", "SESSION_EXPIRED"), porcupine.Illegal)
	checkHistory(t, fmt.Sprintf(history, "info", "TIMEOUT"), porcupine.Ok)
}
