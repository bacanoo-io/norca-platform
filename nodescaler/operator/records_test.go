// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	provider "github.com/bacanoo-io/norca-platform/provider/node"
)

// The servers take an object of 256 KB, so what is written for each node of a group limits how
// large it can be. Of a node that joined, only what is needed is written.
func TestNodeRecords_Size(t *testing.T) {
	const limit = (256 - 4) << 10 // 4 KB for the rest of the object
	o := &observed{nodeOf: map[string]Node{}, seen: map[string]time.Time{}}
	now := time.Date(2026, 12, 25, 10, 0, 0, 123456789, time.UTC)
	for i := range 100 {
		inst := provider.Instance{ID: fmt.Sprintf("i-%017d", i), Name: fmt.Sprintf("workers-dc1-12-%d", i), State: provider.StateRunning,
			RequestID: "eu/workers-dc1/12", CreatedAt: now}
		o.instances = append(o.instances, inst)
		o.seen[inst.ID] = now
		o.nodeOf[instanceKey(inst)] = Node{ID: "8b0f3f0e-6a53-4f6e-9d0a-0123456789ab", Ready: true}
	}
	data, err := json.Marshal(nodeRecords(o, nil, nil, now))
	if err != nil {
		t.Fatal(err)
	}
	most := limit * 100 / len(data)
	t.Logf("a group can have %d nodes", most)
	if most < 1400 {
		t.Fatalf("a group can have %d nodes", most)
	}
}

// An instance has join.deadline to join from when the operator saw it first. One that lost its
// node has it again.
func TestJoin_InstanceLostItsNode(t *testing.T) {
	e, insts := grown(t, 2, nil)
	for _, rec := range e.status()["nodes"].([]any) {
		if doc := rec.(map[string]any); doc["seen"] != nil || doc["node"] == nil {
			t.Fatalf("entry of a node that joined: %v", doc)
		}
	}
	e.advance(24 * time.Hour)
	e.reconcile()
	if err := e.nodes.Purge(t.Context(), "node-"+insts[0].Name); err != nil {
		t.Fatal(err)
	}
	e.reconcile()
	e.advance(15 * time.Minute)
	e.reconcile()
	if n := len(e.eventsOf("JoinTimeout")); n != 0 || len(e.instances()) != 2 {
		t.Fatalf("%d timeouts, instances %v", n, e.instanceIDs())
	}
	e.advance(time.Second)
	e.reconcile()
	if n := len(e.eventsOf("JoinTimeout")); n != 1 {
		t.Fatalf("%d timeouts, instances %v", n, e.instanceIDs())
	}
}
