// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"testing"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

// Keep receipt storage separate from the namespace operation under test.
type receiptView struct {
	kv.Store
	writes map[string][]byte
}

func (v *receiptView) Get(_ int, key string) (kv.Item, error) {
	if b, ok := v.writes[key]; ok {
		return kv.Item{Key: key, Value: b}, nil
	}
	return kv.Item{}, kv.ErrNotFound
}

func (v *receiptView) Txn(_ int, _ []kv.Cond, changes []kv.Mutation) (uint64, error) {
	for _, change := range changes {
		v.writes[change.Key] = change.Value
	}
	return 1, nil
}

func (v *receiptView) DiscardWrites() { clear(v.writes) }

func TestReplayMutationOutcome(t *testing.T) {
	for _, status := range []Status{StBusy, StExists, StNoSpace, StOK} {
		t.Run(status.Name(), func(t *testing.T) {
			v := &receiptView{writes: make(map[string][]byte)}
			attempt := func() ([]lmp.Value, error) {
				if status == StNoSpace || status == StOK {
					// Allocation can fail after an earlier shared ID was acquired.
					v.Txn(0, nil, []kv.Mutation{put("shares/first", 1)})
				}
				if status != StOK {
					return nil, status
				}
				return []lmp.Value{uint64(42)}, nil
			}
			for i := 0; i < 2; i++ {
				got, st, err := mutateOnce(v, "v2-test", attempt)
				if err != nil || st != status {
					t.Fatalf("attempt %d: status %v, error %v", i, st, err)
				}
				if st == StOK && (len(got) != 1 || got[0] != uint64(42)) {
					t.Fatalf("wrong clone result %v", got)
				}
				if _, shared := v.writes["shares/first"]; shared != (st == StOK) {
					t.Fatalf("unexpected ownership after %v", st)
				}
				attempt = func() ([]lmp.Value, error) {
					t.Fatal("duplicate was evaluated again")
					return nil, nil
				}
			}
		})
	}
}

func TestTransientFailureHasNoReceipt(t *testing.T) {
	v := &receiptView{writes: make(map[string][]byte)}
	_, _, err := mutateOnce(v, "v2-test", func() ([]lmp.Value, error) {
		return nil, kv.ErrUnavailable
	})
	if err != kv.ErrUnavailable || len(v.writes) != 0 {
		t.Fatal("transient failure must remain retryable")
	}
}
