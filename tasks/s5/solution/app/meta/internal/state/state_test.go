// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package state

import (
	"encoding/json"
	"slices"
	"testing"

	"tidewater/meta/internal/wal"
)

type builder struct {
	t   *testing.T
	lsn uint64
	st  *State
}

func (b *builder) apply(typ uint32, body any) {
	b.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		b.t.Fatal(err)
	}
	b.lsn++
	if err := b.st.Apply(wal.Record{LSN: b.lsn, Type: typ, Body: raw}); err != nil {
		b.t.Fatal(err)
	}
}

func (b *builder) put(key string, upload, object, version uint64) {
	b.apply(RecUploadBegin, UploadBegin{UploadID: upload, ObjectID: object, Key: key, Size: 5 << 20, Token: key + "-token",
		Chunks: []ChunkPlan{{Index: 0, Length: 4 << 20, Replicas: []string{"c01", "c05", "c09"}}, {Index: 1, Length: 1 << 20, Replicas: []string{"c02", "c06", "c10"}}}})
	b.apply(RecCommit, Commit{UploadID: upload, ObjectID: object, Key: key, Version: version,
		Chunks: []ChunkSum{{Index: 0, CRC32C: "00000001"}, {Index: 1, CRC32C: "00000002"}}})
}

func TestCommitOverwriteDelete(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("k", 1, FirstObjectID, 1)
	b.put("k", 2, FirstObjectID+1, 2)
	entry, ok := b.st.Key("k")
	if !ok || entry.ObjectID != FirstObjectID+1 || entry.Version != 2 {
		t.Fatalf("key entry %+v", entry)
	}
	old, _ := b.st.Object(FirstObjectID)
	if old.Live {
		t.Fatal("superseded object still live")
	}
	b.apply(RecDelete, Delete{Key: "k", Version: 3, Token: "del-1"})
	entry, _ = b.st.Key("k")
	if !entry.Deleted || entry.Version != 3 {
		t.Fatalf("tombstone %+v", entry)
	}
	if d, ok := b.st.DeleteByToken("del-1"); !ok || d.Version != 3 {
		t.Fatal("delete token not remembered")
	}
	if up, next := b.st.NextIDs(); up != 3 || next != FirstObjectID+2 {
		t.Fatalf("next ids %d %d", up, next)
	}
}

func TestReplayIsIdempotent(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("a", 1, FirstObjectID, 1)
	raw, _ := json.Marshal(Delete{Key: "a", Version: 2})
	if err := b.st.Apply(wal.Record{LSN: 1, Type: RecDelete, Body: raw}); err != nil {
		t.Fatal(err)
	}
	if entry, _ := b.st.Key("a"); entry.Deleted {
		t.Fatal("old LSN applied twice")
	}
}

func TestLayoutSetClearsReplicas(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("x", 1, FirstObjectID, 1)
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ReplicasReclaimed,
		Stripes:  []StripeSet{{Index: 0, Generation: 1, Nodes: []string{"c01", "c02", "c03", "c04", "c05", "c06", "c07", "c08", "c09"}}},
		Replicas: [][]string{{}, {}}})
	obj, _ := b.st.Object(FirstObjectID)
	if obj.State != ReplicasReclaimed || len(obj.Chunks[0].Replicas) != 0 || len(obj.Stripes) != 1 || obj.LayoutEpoch != 2 {
		t.Fatalf("layout not applied: %+v", obj)
	}
}

func TestInapplicableRecordIsRefused(t *testing.T) {
	st := New()
	unknown := wal.Record{LSN: 1, Type: 99, Body: json.RawMessage(`{}`)}
	afterGap := wal.Record{LSN: 2, Type: RecDelete, Body: json.RawMessage(`{"key": "k", "version": "1"}`)}
	for _, rec := range []wal.Record{unknown, afterGap} {
		if st.Apply(rec) == nil || st.Applied() != 0 {
			t.Fatalf("record %d of type %d was accepted as the first one", rec.LSN, rec.Type)
		}
	}
}

func TestExpiredUploadIsForgotten(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("committed", 1, FirstObjectID, 1)
	b.apply(RecUploadBegin, UploadBegin{UploadID: 2, ObjectID: FirstObjectID + 1, Key: "k", Size: 1, Token: "abandoned", AtMS: 100})
	if early, due := b.st.StaleUploads(99), b.st.StaleUploads(100); len(early) != 0 || !slices.Equal(due, []uint64{2}) {
		t.Fatalf("stale uploads are %v at 99 ms and %v at 100 ms", early, due)
	}
	if b.st.Forgotten(FirstObjectID + 1) {
		t.Fatal("the object id of an open upload is forgotten")
	}
	b.apply(RecUploadExpire, UploadExpire{UploadID: 1})
	b.apply(RecUploadExpire, UploadExpire{UploadID: 2})
	if up, ok := b.st.Upload(1); !ok || !up.Committed {
		t.Fatal("a committed upload expired")
	}
	_, byID := b.st.Upload(2)
	_, byToken := b.st.UploadByToken("abandoned")
	if byID || byToken || !b.st.Forgotten(FirstObjectID+1) {
		t.Fatal("an expired upload is still known")
	}
	if b.st.Forgotten(FirstObjectID) || b.st.Forgotten(FirstObjectID+2) {
		t.Fatal("a live object or an id that was never allocated is forgotten")
	}
}
