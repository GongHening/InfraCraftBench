// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package state

import "testing"

func TestReplicaReclaimIsReplayed(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("k", 1, FirstObjectID, 1)
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Encoding})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ECDurable})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ReplicasReclaimed})
	reclaimLSN := b.lsn
	obj, _ := b.st.Object(FirstObjectID)
	if obj.ReplicaReclaimLSN != reclaimLSN || len(obj.RetiredReplicas) != 2 ||
		obj.RetiredReplicas[0][0] != "c01" || len(obj.Chunks[0].Replicas) != 0 {
		t.Fatalf("reclaim was not replayed with separate cleanup locations: %+v", obj)
	}
	obj.RetiredReplicas[0][0] = "changed"
	reloaded, _ := b.st.Object(FirstObjectID)
	if reloaded.RetiredReplicas[0][0] != "c01" {
		t.Fatal("reading pending cleanup locations exposed mutable state")
	}
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ReplicasReclaimed, ReclaimComplete: true})
	complete, _ := b.st.Object(FirstObjectID)
	if complete.ReplicaReclaimLSN != 0 || complete.RetiredReplicas != nil || complete.LayoutEpoch != obj.LayoutEpoch {
		t.Fatalf("completed cleanup changed the visible view or retained its pending entries: %+v", complete)
	}
}

func TestOnlyIntentionalRollbackStartsHold(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("k", 1, FirstObjectID, 1)
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Encoding})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Replicated, AtMS: 1000})
	obj, _ := b.st.Object(FirstObjectID)
	if obj.RollbackMS != 0 {
		t.Fatalf("automatically aborted encoding started a rollback hold: %d", obj.RollbackMS)
	}
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Encoding})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Replicated, AtMS: 2000, HoldForRollback: true})
	obj, _ = b.st.Object(FirstObjectID)
	if obj.RollbackMS != 2000 {
		t.Fatalf("intentional abort did not start a rollback hold: %d", obj.RollbackMS)
	}
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Encoding})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ECDurable})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ReplicasReclaimed})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Rehydrating})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Replicated, AtMS: 3000})
	obj, _ = b.st.Object(FirstObjectID)
	if obj.RollbackMS != 3000 {
		t.Fatalf("completed rehydration did not start the hold: %d", obj.RollbackMS)
	}
}

func TestReplicaCyclesDoNotFollowCurrentLayout(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("aba", 1, FirstObjectID, 1)
	var previous uint32
	for _, generation := range []uint32{3, 11, 4294967295} {
		change := LayoutSet{ObjectID: FirstObjectID, State: Encoding,
			Stripes: []StripeSet{{Index: 0, Generation: generation}}}
		b.apply(RecLayoutSet, change)
		b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ECDurable})
		b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ReplicasReclaimed})
		b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Rehydrating})
		obj, _ := b.st.Object(FirstObjectID)
		if obj.ReplicaCycle != previous || obj.RetiredCycle != previous || obj.RestoreCycle() != generation {
			t.Fatalf("lost cycle while restoring: %+v", obj)
		}
		replicas := [][]string{{"c02", "c06", "c10"}, {"c03", "c07", "c11"}}
		b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Replicated,
			Replicas: replicas, Stripes: []StripeSet{}})
		obj, _ = b.st.Object(FirstObjectID)
		if obj.ReplicaCycle != generation || obj.RetiredCycle != previous {
			t.Fatalf("old cleanup adopted a replacement cycle: %+v", obj)
		}
		b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, ReclaimComplete: true})
		b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, FragmentsReclaimed: true})
		previous = generation
	}
}

func TestContainersOfEveryPlanAreReferenced(t *testing.T) {
	b := &builder{t: t, st: New()}
	b.put("k", 1, FirstObjectID, 1)
	fragments := []string{"c01", "c02", "", "", "", "", "c05", "c06", "c09"}
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Encoding,
		Stripes: []StripeSet{{Index: 0, Generation: 2, Nodes: fragments}}})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ECDurable})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: ReplicasReclaimed})
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Rehydrating})
	restored := [][]string{{"c01", "c07", "c11"}, {"c04", "c08", "c12"}}
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Rehydrating, RestoreReplicas: restored})
	obj, _ := b.st.Object(FirstObjectID)
	if !obj.HasReplica("c01", 0, 0) || !obj.HasReplica("c01", 0, 2) || !obj.HasReplica("c12", 1, 2) {
		t.Fatal("a retired or planned replica is not referenced")
	}
	if obj.HasReplica("c07", 0, 0) || obj.HasReplica("c05", 0, 2) || obj.HasReplica("c01", 2, 0) {
		t.Fatal("a replica of another cycle or chunk is referenced")
	}
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Replicated, Replicas: restored, Stripes: []StripeSet{}})
	obj, _ = b.st.Object(FirstObjectID)
	if !obj.HasFragment("c05", 0, 2, 6) || obj.HasFragment("c05", 0, 1, 6) || obj.HasFragment("c05", 0, 2, 7) {
		t.Fatal("retired fragments are not matched by their identity")
	}
	b.apply(RecLayoutSet, LayoutSet{ObjectID: FirstObjectID, State: Replicated, FragmentsReclaimed: true})
	obj, _ = b.st.Object(FirstObjectID)
	if obj.HasFragment("c05", 0, 2, 6) || !obj.HasReplica("c01", 0, 2) {
		t.Fatal("references did not follow the completed rollback")
	}
}
