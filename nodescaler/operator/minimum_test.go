// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"testing"
	"time"
)

// A group without spec.replicas gets its minimum only when nobody else sets the
// scale. The autoscaler writes none while other nodes stand by for the minimum.
func TestReplicas_NotSet(t *testing.T) {
	for _, tt := range []struct {
		name  string
		extra map[string]any
		want  int
	}{
		{"the autoscaler sets it", map[string]any{"enforce": true, "min": 2}, 0},
		{"a dry run", map[string]any{"enforce": false, "min": 2}, 2},
		{"an external engine", map[string]any{"enforce": true, "engine": "external", "min": 2}, 2},
		{"no minimum is written", map[string]any{"enforce": false, "min": 0}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, "")
			tt.extra["replicas"] = nil
			e.putGroup(0, tt.extra)
			e.reconcile()
			e.reconcile()
			if got := len(e.instances()); got != tt.want {
				t.Fatalf("%d instances, want %d", got, tt.want)
			}
			if c := conditionOf(e.status(), CondProvisioned); c["status"] != "True" {
				t.Fatalf("Provisioned: %+v", c)
			}
		})
	}
}

// When spec.replicas is taken out of a group that has nodes, they stay until the
// autoscaler sets the scale again; one that is down for long is still replaced.
func TestReplicas_TakenOut(t *testing.T) {
	e := repairEnv(t, 3, map[string]any{"enforce": true})
	before := e.instanceIDs()
	e.putGroup(0, map[string]any{"enforce": true, "replicas": nil})
	for range 3 {
		e.advance(time.Minute)
		e.reconcile()
	}
	if got := e.instanceIDs(); len(got) != 3 || got[0] != before[0] {
		t.Fatalf("instances %v, before %v", got, before)
	}

	e.nodes.downSince(e.firstNode(), e.now)
	e.advance(16 * time.Minute)
	e.reconcile()
	if e.eventCount("NodeRepaired") != 1 || len(e.instanceIDs()) != 3 {
		t.Fatalf("%d repaired, %d instances", e.eventCount("NodeRepaired"), len(e.instanceIDs()))
	}
}

// All nodes of a group are down, so none is repaired. The one that the autoscaler asks
// for beside them is made all the same.
func TestRepair_HeldDoesNotHoldTheScale(t *testing.T) {
	e := repairEnv(t, 3, nil)
	for _, id := range e.nodeIDs() {
		e.nodes.downSince(id, e.now)
	}
	e.advance(20 * time.Minute)
	e.reconcile()
	if c := conditionOf(e.status(), CondRepairHeld); c["status"] != "True" {
		t.Fatalf("RepairHeld: %+v", c)
	}
	e.putGroup(4, nil)
	e.reconcile()
	if n := len(e.instanceIDs()); n != 4 {
		t.Fatalf("%d instances, want 4", n)
	}
	if e.eventCount("NodeRepaired") != 0 {
		t.Fatal("a node was repaired")
	}
}
