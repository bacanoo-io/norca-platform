// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// repairEnv is an environment whose group has n nodes, all joined.
func repairEnv(t *testing.T, n int, extra map[string]any) *env {
	t.Helper()
	e := newEnv(t, "")
	e.putGroup(n, extra)
	e.reconcile()
	e.joinAll(nil)
	e.reconcile()
	if got := len(e.instances()); got != n {
		t.Fatalf("instances: got %d, want %d", got, n)
	}
	return e
}

// A node that has been down for repair.after while its instance runs is
// replaced: the instance is deleted and the group asks for a new one.
func TestRepair_ReplacesANodeThatIsDown(t *testing.T) {
	e := repairEnv(t, 3, nil)
	downNode := e.firstNode()
	before := e.instanceIDs()

	// Down for less than repair.after (15m by default): left alone.
	e.nodes.downSince(downNode, e.now)
	e.advance(14 * time.Minute)
	e.reconcile()
	if e.eventCount("NodeRepaired") != 0 || !slices.Equal(before, e.instanceIDs()) {
		t.Fatalf("repaired too early: events %d, instances %v", e.eventCount("NodeRepaired"), e.instanceIDs())
	}

	e.advance(2 * time.Minute)
	e.reconcile()
	if e.eventCount("NodeRepaired") != 1 {
		t.Fatalf("NodeRepaired events: %d", e.eventCount("NodeRepaired"))
	}
	// The instance of the node is gone and one more was asked for.
	after := e.instanceIDs()
	if len(after) != 3 {
		t.Fatalf("instances after the repair: %v", after)
	}
	kept := 0
	for _, id := range after {
		if slices.Contains(before, id) {
			kept++
		}
	}
	if kept != 2 {
		t.Fatalf("instances kept: %d of %v, before %v", kept, after, before)
	}
	if c := conditionOf(e.status(), CondRepairHeld); c["status"] != "False" {
		t.Fatalf("RepairHeld: %+v", c)
	}
}

func TestRepair_Settings(t *testing.T) {
	tests := []struct {
		name         string
		repair       map[string]any
		downFor      time.Duration
		wantRepaired int
	}{
		{name: "the default waits fifteen minutes", downFor: 10 * time.Minute, wantRepaired: 0},
		{name: "a shorter time", repair: map[string]any{"after": "5m"}, downFor: 6 * time.Minute, wantRepaired: 1},
		{name: "a longer time", repair: map[string]any{"after": "1h"}, downFor: 30 * time.Minute, wantRepaired: 0},
		{name: "switched off", repair: map[string]any{"enabled": false}, downFor: 2 * time.Hour, wantRepaired: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var extra map[string]any
			if tt.repair != nil {
				extra = map[string]any{"repair": tt.repair}
			}
			e := repairEnv(t, 3, extra)

			e.nodes.downSince(e.firstNode(), e.now)
			e.advance(tt.downFor)
			e.reconcile()

			if got := e.eventCount("NodeRepaired"); got != tt.wantRepaired {
				t.Fatalf("NodeRepaired events: got %d, want %d", got, tt.wantRepaired)
			}
		})
	}
}

// down sets the nodes down.
func (e *env) down(nodes ...string) {
	for _, id := range nodes {
		e.nodes.downSince(id, e.now)
	}
}

// joinNew lets the nodes of the instances join that have none, and returns them.
func (e *env) joinNew() (joined []string) {
	e.t.Helper()
	before := e.nodeIDs()
	e.joinAll(nil)
	for _, id := range e.nodeIDs() {
		if !slices.Contains(before, id) {
			joined = append(joined, id)
		}
	}
	return joined
}

// repairs checks how many nodes were replaced, and the reason of RepairHeld ("NotHeld" when
// it is false).
func (e *env) repairs(when string, want int, reason string) {
	e.t.Helper()
	e.reconcile()
	c := conditionOf(e.status(), CondRepairHeld)
	if got := e.eventCount("NodeRepaired"); got != want || c["reason"] != reason || (c["status"] == "True") != (reason != "NotHeld") {
		e.t.Fatalf("%s: %d nodes replaced, want %d; RepairHeld %+v, want %s", when, got, want, c, reason)
	}
}

// When half or more of the nodes of a group are down, they are replaced one after the
// other, the next one when the replacement of the last is ready, until all are back.
func TestRepair_OneAtATimeWhenTooManyAreDown(t *testing.T) {
	for _, n := range []int{2, 4} {
		e := repairEnv(t, n, nil)
		old := e.instanceIDs()
		e.down(e.nodeIDs()...)
		e.advance(14 * time.Minute)
		e.repairs("a short outage", 0, "NotHeld")

		for i := range n {
			e.advance(2 * time.Minute)
			for range 3 {
				e.repairs("the replacement has not joined", i+1, reasonAfter(n, i))
				e.advance(time.Minute)
			}
			e.joinNew()
		}
		e.repairs("all are replaced", n, "NotHeld")
		if len(e.instanceIDs()) != n || slices.ContainsFunc(e.instanceIDs(), func(id string) bool { return slices.Contains(old, id) }) {
			t.Fatalf("instances %v, before %v", e.instanceIDs(), old)
		}
		if _, ok := e.status()["repair"]; ok {
			t.Fatalf("status.repair is left: %v", e.status()["repair"])
		}
		if got := e.eventCount(CondRepairHeld); got != 1 {
			t.Fatalf("RepairHeld events: %d", got)
		}
	}
}

// reasonAfter is the reason of RepairHeld while the replacement of node i of n joins, all
// n being down at first.
func reasonAfter(n, i int) string {
	if left := n - i; left >= 2 && left*2 >= n {
		return reasonTooManyDown
	}
	return "NotHeld"
}

// A replacement that does not join, that the provider reports as failed or whose node goes
// down is followed by no other one before repair.retry_after. For a new template or
// rolling.generation there is one at once, which takes the place of the one that failed.
func TestRepair_NoSecondReplacement(t *testing.T) {
	for _, tt := range []struct {
		name string
		fail func(e *env)
		left int // instances
		more int // nodes replaced for a new template
	}{
		{"it does not join", func(e *env) { e.advance(16 * time.Minute) }, 4, 0},
		{"the provider reports it as failed", func(e *env) {
			for _, inst := range e.instances() {
				if !slices.Contains(e.nodeIDs(), "node-"+inst.Name) {
					e.mock.Fail("dc1", inst.ID, "Quota", "no room")
				}
			}
		}, 3, 0},
		{"its node goes down", func(e *env) { e.down(e.joinNew()...) }, 4, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			extra := map[string]any{"repair": map[string]any{"retry_after": "24h"}}
			e := repairEnv(t, 4, extra)
			nodes := e.nodeIDs()
			e.down(nodes...)
			e.advance(16 * time.Minute)
			e.repairs("the first", 1, reasonTooManyDown)
			tt.fail(e)
			for range 50 {
				e.repairs("it failed", 1, reasonReplacementFailed)
				e.advance(20 * time.Minute)
			}
			if got := len(e.instances()); got != tt.left {
				t.Fatalf("%d instances, want %d", got, tt.left)
			}
			if got := e.eventCount(CondRepairHeld); got != 2 {
				t.Fatalf("RepairHeld events: %d", got)
			}

			for i, change := range []map[string]any{
				{"rolling": map[string]any{"mode": "manual", "generation": 1}},
				{"node": map[string]any{"parameters": map[string]any{"image": "next"}}},
			} {
				made := lastRequest(e.status())
				maps.Copy(extra, change)
				e.putGroup(4, extra)
				e.reconcile()
				e.repairs("a new chance", 1+tt.more*(i+1), reasonTooManyDown)
				if got := lastRequest(e.status()); got != made+1 || len(e.instances()) != 4 {
					t.Fatalf("request %d after %d, %d instances", got, made, len(e.instances()))
				}
				tt.fail(e)
				e.repairs("it failed again", 1+tt.more*(i+1), reasonReplacementFailed)
			}
		})
	}
}

// The next replacement is made repair.retry_after after the last one failed, in its place, as
// often as it takes, also with a new operator and when the group no longer asks for
// instances because their nodes do not join. The third one joins.
func TestRepair_NextReplacement(t *testing.T) {
	const join = 16 * time.Minute // join.deadline is over
	for _, tt := range []struct {
		name   string
		repair map[string]any
		want   time.Duration
	}{
		{"the shortest", map[string]any{"retry_after": "10m"}, 10 * time.Minute},
		{"not set", nil, time.Hour},
		{"other settings only", map[string]any{"after": "15m"}, time.Hour},
		{"a day", map[string]any{"retry_after": "24h"}, 24 * time.Hour},
		{"a day as 1d", map[string]any{"retry_after": "1d"}, 24 * time.Hour},
	} {
		for _, isRefused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/the provider fails them %t", tt.name, isRefused), func(t *testing.T) {
				extra := map[string]any{"join": map[string]any{"max_failures": 1}}
				if tt.repair != nil {
					extra["repair"] = tt.repair
				}
				e := repairEnv(t, 4, extra)
				e.down(e.nodeIDs()...)
				e.advance(join)
				e.repairs("the first", 1, reasonTooManyDown)
				for i := range 2 {
					made := lastRequest(e.status())
					if isRefused {
						for _, inst := range e.instances() {
							if !slices.Contains(e.nodeIDs(), "node-"+inst.Name) {
								e.mock.Fail("dc1", inst.ID, "Quota", "no room")
							}
						}
					} else {
						e.advance(join)
					}
					e.repairs("it failed", 1, reasonReplacementFailed)
					failed := e.now
					if c := conditionOf(e.status(), CondJoinFailing); (c["status"] == "True") != isRefused {
						t.Fatalf("JoinFailing: %+v", c)
					}
					next := failed.Add(tt.want).UTC().Format(time.RFC3339)
					if msg, _ := conditionOf(e.status(), CondRepairHeld)["message"].(string); !strings.Contains(msg, next) {
						t.Fatalf("the condition does not name %s: %s", next, msg)
					}
					e.r = e.newReconciler()
					e.advance(tt.want - time.Minute)
					e.repairs("not yet", 1, reasonReplacementFailed)
					if got := lastRequest(e.status()); got != made {
						t.Fatalf("try %d: asked for too early: request %d after %d", i, got, made)
					}
					e.advance(time.Minute)
					e.repairs("the next", 1, reasonTooManyDown)
					e.repairs("one only", 1, reasonTooManyDown)
					if got := lastRequest(e.status()); got != made+1 || len(e.instances()) != 4 {
						t.Fatalf("try %d: request %d after %d, %d instances", i, got, made, len(e.instances()))
					}
				}
				if got := len(e.joinNew()); got != 1 {
					t.Fatalf("%d nodes joined", got)
				}
				e.repairs("the third joined, and the next node is replaced", 2, reasonTooManyDown)
				if c := conditionOf(e.status(), CondJoinFailing); c["status"] != "False" {
					t.Fatalf("JoinFailing: %+v", c)
				}
			})
		}
	}
}

// A replacement that is down and protected stays, and is not looked at without a pause.
func TestRepair_ProtectedReplacement(t *testing.T) {
	e := repairEnv(t, 4, nil)
	e.down(e.nodeIDs()...)
	e.advance(16 * time.Minute)
	e.repairs("the first", 1, reasonTooManyDown)
	node := e.joinNew()[0]
	meta := e.meta(node)
	meta[MetaProtect] = "true"
	e.setMeta(node, meta)
	e.down(node)
	e.repairs("it is down", 1, reasonReplacementFailed)
	e.advance(2 * time.Hour)
	e.repairs("protected", 1, reasonReplacementFailed)
	if d := e.reconcile(); d < 30*time.Second {
		t.Fatalf("the next look is in %s", d)
	}

	delete(meta, MetaProtect)
	e.setMeta(node, meta)
	e.repairs("no longer protected", 2, reasonTooManyDown)
	if e.hasNode(node) && slices.Contains(e.instanceIDs(), node) || len(e.instances()) != 4 {
		t.Fatalf("instances %v", e.instanceIDs())
	}
}

// When the outage is over the group gets back to its scale, and an outage that is over
// before repair.after costs nothing.
func TestRepair_OutageEnds(t *testing.T) {
	e := repairEnv(t, 3, map[string]any{"repair": map[string]any{"retry_after": "1d"}})
	nodes := e.nodeIDs()
	for range 5 {
		e.down(nodes...)
		e.advance(10 * time.Minute)
		e.repairs("a short outage", 0, "NotHeld")
		for _, id := range nodes {
			e.nodes.up(id)
		}
		e.advance(2 * time.Hour)
		e.repairs("over", 0, "NotHeld")
	}

	e.down(nodes...)
	e.advance(16 * time.Minute)
	e.repairs("a long outage", 1, reasonTooManyDown)
	e.advance(16 * time.Minute)
	e.repairs("the replacement does not join", 1, reasonReplacementFailed)
	e.advance(5 * time.Hour)
	e.repairs("still down", 1, reasonReplacementFailed)
	made := lastRequest(e.status())
	for _, id := range nodes {
		e.nodes.up(id)
	}

	// The replacement has the time to join again, and is replaced when it does not.
	for range 2 {
		e.repairs("over", 1, "NotHeld")
		if got := lastRequest(e.status()); got != made || len(e.instances()) != 3 {
			t.Fatalf("request %d after %d, %d instances", got, made, len(e.instances()))
		}
		e.advance(10 * time.Minute)
	}
	e.reconcile()
	if got := lastRequest(e.status()); got != made+1 || len(e.instances()) != 3 {
		t.Fatalf("request %d after %d, %d instances", got, made, len(e.instances()))
	}
}

// While no instance is asked for, none is deleted when too many nodes are down: the
// autoscaler has set no scale, or the nodes do not join.
func TestRepair_HeldWhenNoneIsAskedFor(t *testing.T) {
	e := repairEnv(t, 3, map[string]any{"enforce": true})
	e.putGroup(0, map[string]any{"enforce": true, "replicas": nil})
	e.down(e.nodeIDs()...)
	e.advance(time.Hour)
	e.repairs("no scale", 0, reasonNotReplaced)
	if got := len(e.instances()); got != 3 {
		t.Fatalf("%d instances", got)
	}
}

// status.repair is written before the instance is deleted: when that is lost, or the
// deletion fails, the next look deletes one instance and not two.
func TestRepair_LostWrites(t *testing.T) {
	e := repairEnv(t, 3, nil)
	e.down(e.nodeIDs()...)
	e.advance(16 * time.Minute)
	status := e.status()
	e.repairs("the first", 1, reasonTooManyDown)

	// The write after the deletion is lost.
	status["repair"] = e.status()["repair"]
	e.setStatus(status)
	e.repairs("again", 1, reasonTooManyDown)
	if got := len(e.instances()); got != 3 {
		t.Fatalf("%d instances", got)
	}

	// The deletion did not happen.
	e = repairEnv(t, 3, nil)
	e.down(e.nodeIDs()...)
	e.advance(16 * time.Minute)
	status = e.status()
	status["repair"] = (map[string]any{"request": lastRequest(status), "revision": readJoinState(status).Revision})
	e.setStatus(status)
	e.repairs("not deleted", 1, reasonTooManyDown)
}

// A replacement whose status write was lost, and that is deleted as it failed, is followed by
// one replacement: its request has a number of its own, by which it is known.
func TestRepair_NumberOfAFailedReplacement(t *testing.T) {
	for _, isRefused := range []bool{false, true} {
		e := repairEnv(t, 3, nil)
		e.down(e.nodeIDs()...)
		e.advance(16 * time.Minute)
		last := lastRequest(e.status())
		e.repairs("the first", 1, reasonTooManyDown)
		status := e.status()
		status["lastRequest"] = last
		delete(status, "pendingRequests")
		e.setStatus(status)
		e.advance(16 * time.Minute)
		e.repairs("it did not join", 1, reasonReplacementFailed)
		e.advance(time.Hour)
		if isRefused { // at the first try
			e.mock.SetMax("dc1", 1)
			e.repairs("the provider makes none", 1, reasonTooManyDown)
			e.mock.SetMax("dc1", 5)
		}
		for range 3 {
			e.repairs("the next", 1, reasonTooManyDown)
			if got := len(e.instances()); got != 3 {
				t.Fatalf("%d instances", got)
			}
		}
		if e.instances()[2].RequestID != "eu/workers-dc1/3" {
			t.Fatalf("instances %+v", e.instances())
		}
	}
}

// The only node of a group is repaired: one node down is never "too many".
func TestRepair_TheOnlyNodeOfAGroup(t *testing.T) {
	e := repairEnv(t, 1, nil)
	before := e.instanceIDs()

	e.nodes.downSince(e.firstNode(), e.now)
	e.advance(16 * time.Minute)
	e.reconcile()

	if e.eventCount("NodeRepaired") != 1 {
		t.Fatalf("NodeRepaired events: %d", e.eventCount("NodeRepaired"))
	}
	after := e.instanceIDs()
	if len(after) != 1 || after[0] == before[0] {
		t.Fatalf("instances: before %v, after %v", before, after)
	}
}

// A node that carries the protect mark is never replaced.
func TestRepair_ProtectedNode(t *testing.T) {
	e := repairEnv(t, 3, nil)
	node := e.firstNode()
	meta := e.meta(node)
	meta[MetaProtect] = "true"
	e.setMeta(node, meta)

	e.nodes.downSince(node, e.now)
	e.advance(time.Hour)
	e.reconcile()

	if e.eventCount("NodeRepaired") != 0 {
		t.Fatalf("a protected node was repaired")
	}
}
