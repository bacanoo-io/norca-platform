// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"slices"
	"strings"
	"testing"
	"time"

	provider "github.com/bacanoo-io/norca-platform/provider/node"
)

// deletionEnv is a group of two instances, the first with a ready node, the
// second without one, and the group marked for deletion.
func deletionEnv(t *testing.T, extra map[string]any) (*env, []string) {
	t.Helper()
	e := newEnv(t, "")
	e.putGroup(2, extra)
	e.reconcile()
	if g := e.backend.GetObject(NodeGroupKind, "", "workers-dc1"); !slices.Contains(g.Finalizers, Finalizer) {
		t.Fatalf("no finalizer: %v", g.Finalizers)
	}
	insts := e.instances()
	if len(insts) != 2 {
		t.Fatalf("instances: %+v", insts)
	}
	slices.SortFunc(insts, func(a, b provider.Instance) int { return strings.Compare(a.Name, b.Name) })
	e.nodes.set(Node{ID: "n1", Name: "node-1", Instance: insts[0].Name, Group: "workers-dc1", Ready: true, Eligible: true})
	e.reconcile()
	e.backend.RemoveObject(NodeGroupKind, "", "workers-dc1")
	if g := e.backend.GetObject(NodeGroupKind, "", "workers-dc1"); g == nil || g.DeletionTime == 0 {
		t.Fatal("the group is not kept by the finalizer")
	}
	return e, []string{insts[0].ID, insts[1].ID}
}

func (e *env) gone() bool {
	return e.backend.GetObject(NodeGroupKind, "", "workers-dc1") == nil
}

func (e *env) instanceIDs() []string {
	var ids []string
	for _, inst := range e.instances() {
		ids = append(ids, inst.ID)
	}
	slices.Sort(ids)
	return ids
}

func TestDeletion_Drain(t *testing.T) {
	e, ids := deletionEnv(t, nil)

	// The instance without a node goes at once; the node of the other is
	// drained, and its instance stays until the drain is complete.
	e.reconcile()
	if got := e.instanceIDs(); !slices.Equal(got, ids[:1]) {
		t.Fatalf("instances %v, want %v", got, ids[:1])
	}
	if !slices.Equal(e.nodes.drains, []string{"n1"}) {
		t.Fatalf("drains: %v", e.nodes.drains)
	}
	if e.gone() {
		t.Fatal("the group went before its node was drained")
	}
	st := e.status()
	if d, _ := st["deletion"].(map[string]any); d["policy"] != "drain" || len(d["waiting"].([]any)) != 1 {
		t.Fatalf("status.deletion: %+v", st["deletion"])
	}
	if c := conditionOf(st, CondDeletionBlocked); c["status"] != "False" {
		t.Fatalf("DeletionBlocked: %+v", c)
	}

	// Still draining: nothing more happens, the drain is not started again.
	e.reconcile()
	if len(e.nodes.drains) != 1 || len(e.instances()) != 1 {
		t.Fatalf("drains %v, instances %v", e.nodes.drains, e.instanceIDs())
	}

	// The drain is complete: the instance is deleted, and the group waits
	// for its node to go down.
	e.nodes.finishDrain("n1")
	e.reconcile()
	if n := len(e.instances()); n != 0 {
		t.Fatalf("%d instances left", n)
	}
	if e.gone() {
		t.Fatal("the group went before the node of its last instance went down")
	}

	// The node goes down: it is purged and the group goes.
	e.nodes.down("n1")
	e.reconcile()
	if !slices.Equal(e.nodes.purged, []string{"n1"}) {
		t.Fatalf("purged: %v", e.nodes.purged)
	}
	if !e.gone() {
		t.Fatal("the group is still there")
	}
}

func TestDeletion_Terminate(t *testing.T) {
	e, _ := deletionEnv(t, map[string]any{"deletion": map[string]any{"policy": "terminate"}})
	e.reconcile()
	if n := len(e.instances()); n != 0 || len(e.nodes.drains) != 0 {
		t.Fatalf("%d instances left, drains %v", n, e.nodes.drains)
	}
	e.nodes.down("n1")
	e.reconcile()
	if !e.gone() || !slices.Equal(e.nodes.purged, []string{"n1"}) {
		t.Fatalf("gone %t, purged %v", e.gone(), e.nodes.purged)
	}
}

func TestDeletion_Orphan(t *testing.T) {
	e, ids := deletionEnv(t, map[string]any{"deletion": map[string]any{"policy": "orphan"}})
	e.reconcile()
	if !e.gone() {
		t.Fatal("the group is still there")
	}
	if got := e.instanceIDs(); !slices.Equal(got, ids) {
		t.Fatalf("instances %v, want %v", got, ids)
	}
	if len(e.nodes.drains) != 0 || len(e.nodes.purged) != 0 {
		t.Fatalf("drains %v, purged %v", e.nodes.drains, e.nodes.purged)
	}
}

func TestDeletion_BlockedThenTerminate(t *testing.T) {
	e, _ := deletionEnv(t, map[string]any{"deletion": map[string]any{"drain_timeout": "30m"}})
	g := e.backend.GetObject(NodeGroupKind, "", "workers-dc1")
	e.now = time.Unix(0, g.DeletionTime)
	e.registerProvider(e.now, "")
	e.reconcile() // the drain starts

	// The drain does not finish: after drain_timeout the deletion is blocked.
	e.now = e.now.Add(31 * time.Minute)
	e.registerProvider(e.now, "")
	e.reconcile()
	c := conditionOf(e.status(), CondDeletionBlocked)
	if c["status"] != "True" || c["reason"] != "DrainTimeout" {
		t.Fatalf("DeletionBlocked: %+v", c)
	}
	if !e.hasEvent(CondDeletionBlocked) || len(e.instances()) != 1 {
		t.Fatalf("events %v, instances %v", e.backend.ObjectEvents(NodeGroupKind, "", "workers-dc1"), e.instanceIDs())
	}

	// A person chooses terminate: the instance is deleted at once.
	e.putGroup(2, map[string]any{"deletion": map[string]any{"policy": "terminate"}})
	e.reconcile()
	if n := len(e.instances()); n != 0 {
		t.Fatalf("%d instances left", n)
	}
	e.nodes.down("n1")
	e.reconcile()
	if !e.gone() {
		t.Fatal("the group is still there")
	}
}

// A drain that ended with work left on the node does not let the instance go: the
// deletion waits for the work, or for a person.
func TestDeletion_WorkLeftAfterTheDrain(t *testing.T) {
	setup := func(t *testing.T) *env {
		e, _ := deletionEnv(t, map[string]any{"deletion": map[string]any{"drain_timeout": "30m"}})
		e.now = time.Unix(0, e.backend.GetObject(NodeGroupKind, "", "workers-dc1").DeletionTime)
		e.advance(0)
		e.reconcile() // the drain starts
		e.advance(16 * time.Minute)
		e.leaveWork("n1", allocs("web", 1))
		e.reconcile()
		waiting, _ := e.status()["deletion"].(map[string]any)["waiting"].([]any)
		if len(e.instances()) != 1 || len(waiting) != 1 {
			t.Fatalf("instances %v, waiting %v", e.instanceIDs(), waiting)
		}
		if why, _ := waiting[0].(string); !strings.Contains(why, "node-1") || !strings.Contains(why, "web-a") {
			t.Fatalf("waiting: %v", waiting)
		}
		if c := conditionOf(e.status(), CondDeletionBlocked); c["status"] != "False" {
			t.Fatalf("DeletionBlocked before drain_timeout: %+v", c)
		}
		// After drain_timeout it is blocked, and it goes on waiting without
		// another drain.
		for range 20 {
			e.advance(time.Hour)
			e.reconcile()
		}
		c := conditionOf(e.status(), CondDeletionBlocked)
		if msg, _ := c["message"].(string); c["status"] != "True" || !strings.Contains(msg, "web-a") {
			t.Fatalf("DeletionBlocked: %+v", c)
		}
		if len(e.instances()) != 1 || len(e.nodes.drains) != 1 || e.eventCount(CondDeletionBlocked) != 1 {
			t.Fatalf("instances %v, drains %v, DeletionBlocked events %d", e.instanceIDs(), e.nodes.drains, e.eventCount(CondDeletionBlocked))
		}
		return e
	}
	t.Run("the work ends", func(t *testing.T) {
		e := setup(t)
		e.nodes.finishDrain("n1")
		e.reconcile()
		if len(e.instances()) != 0 {
			t.Fatalf("instances %v", e.instanceIDs())
		}
	})
	for _, policy := range []string{deletionTerminate, deletionOrphan} {
		t.Run(policy, func(t *testing.T) {
			e := setup(t)
			e.putGroup(2, map[string]any{"deletion": map[string]any{"policy": policy}})
			e.reconcile()
			if n := len(e.instances()); (n == 0) != (policy == deletionTerminate) || e.gone() != (policy == deletionOrphan) {
				t.Fatalf("%d instances, group gone %t", n, e.gone())
			}
		})
	}
}

// Work that the drain stopped holds the instance too, also when the servers have
// forgotten the allocation.
func TestDeletion_WorkStoppedByTheDrain(t *testing.T) {
	e, _ := deletionEnv(t, nil)
	e.reconcile()
	e.stopWork("n1", allocs("web", 1))
	e.reconcile()
	e.nodes.mu.Lock()
	e.nodes.detail("n1").Stopped = nil
	e.nodes.mu.Unlock()
	for range 5 {
		e.advance(time.Hour)
		e.reconcile()
	}
	if e.gone() {
		t.Fatal("the group and its instance went with the work waiting")
	}
	waiting, _ := e.status()["deletion"].(map[string]any)["waiting"].([]any)
	if len(e.instances()) != 1 || len(waiting) != 1 || !strings.Contains(waiting[0].(string), "web-a") || len(e.nodes.drains) != 1 {
		t.Fatalf("instances %v, waiting %v, drains %v", e.instanceIDs(), waiting, e.nodes.drains)
	}
	e.nodes.unplaced = nil // it has a place now
	e.reconcile()
	if len(e.instances()) != 0 {
		t.Fatalf("instances %v", e.instanceIDs())
	}
}

func TestDeletion_NodeStaysUp(t *testing.T) {
	e, _ := deletionEnv(t, map[string]any{"deletion": map[string]any{"policy": "terminate"}})
	e.reconcile()
	// The node of the deleted instance stays up: it is waited for downWait,
	// then left as it is, and the group goes.
	e.now = e.now.Add(downWait + time.Minute)
	e.registerProvider(e.now, "")
	e.reconcile()
	if !e.gone() || len(e.nodes.purged) != 0 {
		t.Fatalf("gone %t, purged %v", e.gone(), e.nodes.purged)
	}
}

// joinRecords counts the join records of the two instances of the first
// request of the group.
func (e *env) joinRecords() int {
	n := 0
	for _, inst := range []string{"eu-workers-dc1-1-1", "eu-workers-dc1-1-2"} {
		if e.backend.GetVariable("default", "nodescaler/join/eu/"+inst) != nil {
			n++
		}
	}
	return n
}

// A group deleted while the listing of the provider does not show the
// instances of a request yet waits for them: the deletion deletes them when
// the listing shows them, and their join records go with them (review
// finding CON-6k: the group went at once, with the join records, and the
// machines were left for the orphan sweep).
func TestDeletion_WaitsForInstancesNotListed(t *testing.T) {
	e, _ := joinEnv(t)
	e.putGroup(2, map[string]any{"deletion": map[string]any{"policy": "terminate"}})
	e.reconcile()
	if n := len(e.instances()); n != 2 || e.joinRecords() != 2 {
		t.Fatalf("%d instances, %d join records", n, e.joinRecords())
	}
	e.lag.hide(hideAll)
	e.backend.RemoveObject(NodeGroupKind, "", "workers-dc1")

	// Within the grace time: the group stays, and so do the records.
	for range 2 {
		d := e.reconcile()
		if e.gone() {
			t.Fatalf("the group went while the listing does not show %d instances of its request", len(e.instances()))
		}
		if d != e.r.cfg.JoinCheck {
			t.Fatalf("requeue %v, want the join check", d)
		}
	}
	if n := e.joinRecords(); n != 2 {
		t.Fatalf("%d join records while the instances are waited for, want 2", n)
	}
	st := e.status()
	d, _ := st["deletion"].(map[string]any)
	waiting, _ := d["waiting"].([]any)
	if len(waiting) != 1 || !strings.Contains(waiting[0].(string), "2 instances of request eu/workers-dc1/1") {
		t.Fatalf("status.deletion: %+v", st["deletion"])
	}
	if p := pendingOf(st); len(p) != 1 || p[0]["count"] != 2.0 {
		t.Fatalf("pendingRequests: %+v", p)
	}
	if asked := e.lag.asked(); len(asked) != 1 {
		t.Fatalf("a deleted group asked for instances: %v", asked)
	}

	// One is listed: it is deleted, the other is still waited for.
	insts := e.instances()
	e.lag.hide(func(i provider.Instance) bool { return i.ID != insts[0].ID })
	e.reconcile()
	if got := e.instanceIDs(); !slices.Equal(got, []string{insts[1].ID}) || e.gone() {
		t.Fatalf("instances %v, gone %t; want only %s and the group", got, e.gone(), insts[1].ID)
	}
	if p := pendingOf(e.status()); len(p) != 1 || len(p[0]["listed"].([]any)) != 1 {
		t.Fatalf("pendingRequests: %+v", p)
	}

	// The other is listed: it is deleted, and the group goes with the records.
	e.lag.hide(nil)
	e.reconcile()
	if n := len(e.instances()); n != 0 || !e.gone() {
		t.Fatalf("%d instances left, gone %t", n, e.gone())
	}
	if n := e.joinRecords(); n != 0 {
		t.Fatalf("%d join records after the deletion", n)
	}
}

// The deletion does not wait for ever: after the grace time the instances
// that no listing has shown count as not there, as they do for the scale.
func TestDeletion_GraceTimeOfInstancesNotListed(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, map[string]any{"deletion": map[string]any{"policy": "terminate"}})
	e.reconcile()
	e.lag.hide(hideAll)
	e.backend.RemoveObject(NodeGroupKind, "", "workers-dc1")

	e.advance(e.r.cfg.ListGrace)
	e.reconcile()
	if e.gone() {
		t.Fatal("the group went within the grace time")
	}
	e.advance(time.Second)
	e.reconcile()
	if !e.gone() {
		t.Fatal("the group is still there after the grace time")
	}
	if asked := e.lag.asked(); len(asked) != 1 {
		t.Fatalf("a deleted group asked for instances: %v", asked)
	}
}

// With the policy orphan nothing is waited for: the instances stay anyway.
func TestDeletion_OrphanDoesNotWaitForTheListing(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, map[string]any{"deletion": map[string]any{"policy": "orphan"}})
	e.reconcile()
	e.lag.hide(hideAll)
	e.backend.RemoveObject(NodeGroupKind, "", "workers-dc1")
	e.reconcile()
	if !e.gone() || len(e.instances()) != 2 {
		t.Fatalf("gone %t, %d instances", e.gone(), len(e.instances()))
	}
}

func TestDeletion_DisabledGroupHasNoFinalizer(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(1, map[string]any{"enabled": false})
	e.reconcile()
	if g := e.backend.GetObject(NodeGroupKind, "", "workers-dc1"); len(g.Finalizers) != 0 {
		t.Fatalf("finalizers: %v", g.Finalizers)
	}
	e.backend.RemoveObject(NodeGroupKind, "", "workers-dc1")
	if !e.gone() {
		t.Fatal("the group is kept")
	}
}
