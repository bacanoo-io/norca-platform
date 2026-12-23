// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bacanoo-io/norca-platform/nodescaler/bootstrap"
	provider "github.com/bacanoo-io/norca-platform/provider/node"
)

// leaveWork ends the drain of a node at its deadline with work that has no other
// place: the scheduler lets it run on.
func (e *env) leaveWork(id string, left []NodeAlloc) {
	e.nodes.mu.Lock()
	defer e.nodes.mu.Unlock()
	d := e.nodes.detail(id)
	d.Draining, d.LastDrain, d.DrainEnded, d.Allocs = false, "complete", e.now, left
}

// play plays the world for n rounds of the given length as settle does, but the
// work of the stuck nodes stays at each drain. It returns the most instances
// at a time and the names of all instances it saw.
func (e *env) play(n int, step time.Duration, stuck map[string][]NodeAlloc) (int, map[string]bool) {
	e.t.Helper()
	most, seen := 0, map[string]bool{}
	for range n {
		e.advance(step)
		e.joinAll(nil)
		live := map[string]bool{}
		for _, inst := range e.instances() {
			live[inst.Name], seen[inst.Name] = true, true
		}
		most = max(most, len(live))
		e.nodes.mu.Lock()
		nodes := slices.Clone(e.nodes.nodes)
		e.nodes.mu.Unlock()
		for _, node := range nodes {
			d, err := e.nodes.Detail(e.t.Context(), node.ID)
			switch {
			case err != nil:
				e.t.Fatal(err)
			case !live[node.Instance]:
				e.nodes.down(node.ID)
			case d.Draining && stuck[node.ID] != nil:
				e.leaveWork(node.ID, stuck[node.ID])
			case d.Draining:
				e.nodes.finishDrain(node.ID)
			}
		}
		e.reconcile()
	}
	return most, seen
}

// drainedWithWorkLeft is a group of n nodes whose first one is marked, its new node
// ready, and its drain ended with an allocation of web left on it.
func drainedWithWorkLeft(t *testing.T, n int) (*env, string) {
	t.Helper()
	e := rollEnv(t, n, nil)
	old := e.firstNode()
	e.setMeta(old, map[string]string{MetaReplace: "true"})
	e.reconcile()
	e.joinAll(nil)
	e.reconcile()
	if !slices.Equal(e.nodes.drains, []string{old}) {
		t.Fatalf("drains: %v", e.nodes.drains)
	}
	e.advance(15 * time.Minute)
	e.leaveWork(old, allocs("web", 1))
	e.reconcile()
	return e, old
}

func (e *env) hasNode(id string) bool {
	return slices.ContainsFunc(e.instances(), func(i provider.Instance) bool { return "node-"+i.Name == id })
}

func TestRollout_WorkLeftAfterTheDrain(t *testing.T) {
	e, old := drainedWithWorkLeft(t, 3)

	// The scheduler still looks for a place.
	if !e.hasNode(old) || len(e.rollout().Replacing) != 1 {
		t.Fatalf("node there %t, rollout %+v", e.hasNode(old), e.status()["rollout"])
	}

	// It finds none: the node is given back and the replacements wait. The node
	// is the least busy one.
	e.nodes.mu.Lock()
	for _, n := range e.nodes.nodes {
		if n.ID != old {
			e.nodes.detail(n.ID).Allocs = allocs("api", 3)
		}
	}
	e.nodes.mu.Unlock()
	e.advance(drainGrace + time.Second)
	e.reconcile()
	ro := e.rollout()
	if !e.hasNode(old) || len(ro.Replacing) != 0 || !e.eligible(old) || ro.Backoff.Vetoes != 1 {
		t.Fatalf("node there %t, eligible %t, rollout %+v", e.hasNode(old), e.eligible(old), e.status()["rollout"])
	}
	c := conditionOf(e.status(), CondRollBlocked)
	if msg, _ := c["message"].(string); c["status"] != "True" || c["reason"] != "DrainStuck" ||
		!strings.Contains(msg, old) || !strings.Contains(msg, "web-a") {
		t.Fatalf("RollBlocked: %+v", c)
	}

	// The group goes back to its scale, without the node whose work has no
	// other place, and the tries of the next days buy no node.
	stuck := map[string][]NodeAlloc{old: allocs("web", 1)}
	e.play(8, time.Minute, stuck) // within the backoff
	if n := len(e.instances()); n != 3 || !e.hasNode(old) {
		t.Fatalf("%d instances for a scale of 3, node there %t, status %+v", n, e.hasNode(old), e.status())
	}
	if n := len(e.nodes.drains); n != 2 {
		t.Fatalf("%d drains, want the one of the replacement and one for the scale: %v", n, e.nodes.drains)
	}
	tries := len(e.nodes.drains)
	most, seen := e.play(96, 30*time.Minute, stuck)
	if most != 3 || len(seen) != 3 || !e.hasNode(old) {
		t.Fatalf("at most %d instances, %d in all, node there %t", most, len(seen), e.hasNode(old))
	}
	if got := len(e.nodes.drains) - tries; got < 5 || got > 12 {
		t.Fatalf("%d tries in two days", got)
	}
	if c := conditionOf(e.status(), CondRollBlocked); c["status"] != "True" {
		t.Fatalf("RollBlocked: %+v", c)
	}

	// The work finds a place: the node is replaced.
	e.nodes.finishDrain(old)
	e.play(20, 30*time.Minute, nil)
	if e.hasNode(old) || len(e.instances()) != 3 {
		t.Fatalf("node there %t, %d instances", e.hasNode(old), len(e.instances()))
	}
	if c := conditionOf(e.status(), CondRollBlocked); c["status"] != "False" {
		t.Fatalf("RollBlocked: %+v", c)
	}
}

// A node whose work has no other place does not keep the others from their
// replacement.
func TestRollout_WorkLeftLetsTheOthersGo(t *testing.T) {
	e := rollEnv(t, 3, nil)
	first := e.nodeIDs()
	for _, id := range first {
		e.setMeta(id, map[string]string{MetaReplace: "true"})
	}
	old := first[0]
	e.play(200, 10*time.Minute, map[string][]NodeAlloc{old: allocs("web", 1)})
	if !e.hasNode(old) || e.hasNode(first[1]) || e.hasNode(first[2]) || len(e.instances()) != 3 {
		t.Fatalf("instances %v, first nodes %v, status %+v", e.instanceIDs(), first, e.status()["rollout"])
	}
}

// Another template may make a node that has room for the work: it is asked for
// first again.
func TestRollout_WorkLeftAndANewTemplate(t *testing.T) {
	e, old := drainedWithWorkLeft(t, 3)
	stuck := map[string][]NodeAlloc{old: allocs("web", 1)}
	e.play(12, time.Minute, stuck)
	e.putGroup(3, map[string]any{"enforce": true, "rolling": map[string]any{"generation": 2}})
	e.advance(time.Hour)
	e.reconcile()
	ro := e.rollout()
	if len(ro.Replacing) != 1 || ro.Replacing[0].Node != old || !ro.Replacing[0].Surge {
		t.Fatalf("rollout: %+v", e.status()["rollout"])
	}
}

// A node that was drained first, because the one new node at a time was for
// another, gets a new node first at the next try.
func TestRollout_WorkLeftWithoutANewNode(t *testing.T) {
	e := rollEnv(t, 4, map[string]any{"rolling": map[string]any{"max_unavailable": 2, "max_surge": 1}})
	ids := e.nodeIDs()
	for _, id := range ids[:2] {
		e.setMeta(id, map[string]string{MetaReplace: "true"})
	}
	e.reconcile()
	ro := e.rollout()
	if len(ro.Replacing) != 2 || !ro.Replacing[0].Surge || ro.Replacing[1].Surge {
		t.Fatalf("rollout: %+v", e.status()["rollout"])
	}
	stuck := ro.Replacing[1].Node
	most, _ := e.play(60, time.Minute, map[string][]NodeAlloc{stuck: allocs("web", 1)})
	if ro := e.rollout(); len(ro.Left) != 1 || !ro.Left[0].Surged || most != 5 {
		t.Fatalf("at most %d instances, rollout %+v", most, e.status()["rollout"])
	}
}

// At its hard limit the node goes with the work that has no other place, and an
// event names it: the end of the certificate would take the node anyway.
func TestRollout_WorkLeftAtTheHardLimit(t *testing.T) {
	expireAt := func(e *env, id string, hard time.Time) {
		// A life of 60 days, the hard limit five days before its end.
		end := hard.Add(5 * 24 * time.Hour)
		e.setMeta(id, map[string]string{MetaCreatedAt: end.Add(-60 * 24 * time.Hour).UTC().Format(time.RFC3339),
			bootstrap.MetaCertExpires: end.UTC().Format(time.RFC3339)})
	}
	check := func(t *testing.T, e *env, old string) {
		t.Helper()
		if e.hasNode(old) {
			t.Fatalf("the node stays: %+v", e.status()["rollout"])
		}
		got := e.eventsOf("WorkStopped")
		if len(got) != 1 || !strings.Contains(got[0], old) || !strings.Contains(got[0], "web-a") || !strings.Contains(got[0], "web-b") {
			t.Fatalf("WorkStopped events: %v", got)
		}
	}
	t.Run("it reached the limit", func(t *testing.T) {
		e := rollEnv(t, 3, nil)
		old := e.firstNode()
		expireAt(e, old, e.now)
		e.play(4, 5*time.Minute, map[string][]NodeAlloc{old: allocs("web", 2)})
		if !e.hasNode(old) {
			t.Fatal("the node went before the scheduler had its time")
		}
		e.play(6, 5*time.Minute, map[string][]NodeAlloc{old: allocs("web", 2)})
		check(t, e, old)
		if n := len(e.instances()); n != 3 {
			t.Fatalf("%d instances", n)
		}
	})
	t.Run("the drain hangs", func(t *testing.T) {
		e := rollEnv(t, 3, nil)
		old := e.firstNode()
		expireAt(e, old, e.now)
		e.reconcile()
		e.joinAll(nil)
		e.reconcile()
		e.nodes.mu.Lock()
		e.nodes.detail(old).Allocs = allocs("web", 2)
		e.nodes.mu.Unlock()
		e.advance(20*time.Minute + time.Second)
		e.reconcile()
		check(t, e, old)
	})
	t.Run("after tries that failed", func(t *testing.T) {
		e, old := drainedWithWorkLeft(t, 3)
		stuck := map[string][]NodeAlloc{old: allocs("web", 2)}
		expireAt(e, old, e.now.Add(24*time.Hour))
		e.play(40, 30*time.Minute, stuck)
		if !e.hasNode(old) {
			t.Fatal("the node went before its limit")
		}
		e.play(20, 30*time.Minute, stuck)
		check(t, e, old)
	})
	t.Run("no other node may go", func(t *testing.T) {
		// The new node of the failed try can't go (all are protected), so the
		// group is above its scale when the limit comes.
		e, old := drainedWithWorkLeft(t, 3)
		for _, id := range e.nodeIDs() {
			if id != old {
				e.setMeta(id, map[string]string{MetaProtect: "true"})
			}
		}
		stuck := map[string][]NodeAlloc{old: allocs("web", 2)}
		expireAt(e, old, e.now.Add(24*time.Hour))
		e.play(20, 30*time.Minute, stuck)
		if n := len(e.instances()); n != 4 || !e.hasNode(old) {
			t.Fatalf("%d instances, node there %t", n, e.hasNode(old))
		}
		_, seen := e.play(40, 30*time.Minute, stuck)
		check(t, e, old)
		if n := len(e.instances()); n != 3 || len(seen) != 4 {
			t.Fatalf("%d instances, %d in all", n, len(seen))
		}
	})
}

// stopWork ends the drain of a node: the scheduler stopped its work and has no
// other place for it.
func (e *env) stopWork(id string, stopped []NodeAlloc) {
	e.nodes.mu.Lock()
	defer e.nodes.mu.Unlock()
	d := e.nodes.detail(id)
	d.Draining, d.LastDrain, d.DrainEnded, d.Allocs, d.Stopped = false, "complete", e.now, nil, stopped
	e.nodes.unplaced = map[string]bool{}
	for _, a := range stopped {
		e.nodes.unplaced[a.JobID] = true
	}
}

// startAgain is the scheduler that places the work that waits on its node, which
// takes work again.
func (e *env) startAgain(id string) {
	e.t.Helper()
	if !e.eligible(id) {
		e.t.Fatal("the node takes no work")
	}
	e.nodes.mu.Lock()
	defer e.nodes.mu.Unlock()
	d := e.nodes.detail(id)
	for _, a := range d.Stopped {
		a.ID += "-2"
		d.Allocs = append(d.Allocs, a)
	}
	e.nodes.unplaced = nil
}

func TestRollout_WorkStoppedByTheDrain(t *testing.T) {
	setup := func(t *testing.T, extra map[string]any) (*env, string) {
		e := rollEnv(t, 3, extra)
		old := e.firstNode()
		e.setMeta(old, map[string]string{MetaReplace: "true"})
		e.reconcile()
		e.joinAll(nil)
		e.reconcile()
		e.advance(time.Minute)
		e.stopWork(old, allocs("web", 1))
		e.reconcile()
		return e, old
	}
	t.Run("it has no other place", func(t *testing.T) {
		e, old := setup(t, nil)
		if !e.hasNode(old) || len(e.rollout().Replacing) != 1 {
			t.Fatalf("node there %t, rollout %+v", e.hasNode(old), e.status()["rollout"])
		}
		e.advance(placeWait)
		e.reconcile()
		c := conditionOf(e.status(), CondRollBlocked)
		if msg, _ := c["message"].(string); !e.hasNode(old) || !e.eligible(old) || c["status"] != "True" ||
			!strings.Contains(msg, old) || !strings.Contains(msg, "web-a") {
			t.Fatalf("node there %t, eligible %t, RollBlocked %+v", e.hasNode(old), e.eligible(old), c)
		}

		// It starts again on the node, and no try of the next days stops it.
		e.startAgain(old)
		_, seen := e.play(96, 30*time.Minute, nil)
		if !e.hasNode(old) || len(e.instances()) != 3 || len(seen) != 4 {
			t.Fatalf("node there %t, instances %v, %d in all", e.hasNode(old), e.instanceIDs(), len(seen))
		}
		if n := len(slices.DeleteFunc(slices.Clone(e.nodes.drains), func(id string) bool { return id != old })); n != 1 {
			t.Fatalf("%d drains of the node", n)
		}
		if c := conditionOf(e.status(), CondRollBlocked); c["status"] != "True" {
			t.Fatalf("RollBlocked: %+v", c)
		}

		// The job goes: the node is replaced.
		e.nodes.mu.Lock()
		e.nodes.detail(old).Allocs = nil
		e.nodes.mu.Unlock()
		e.play(10, 30*time.Minute, nil)
		if c := conditionOf(e.status(), CondRollBlocked); e.hasNode(old) || c["status"] != "False" {
			t.Fatalf("node there %t, RollBlocked %+v", e.hasNode(old), c)
		}
	})
	t.Run("it finds a place", func(t *testing.T) {
		e, old := setup(t, nil)
		e.nodes.unplaced = nil
		e.reconcile()
		if e.hasNode(old) {
			t.Fatalf("the node stays: %+v", e.status()["rollout"])
		}
	})
	t.Run("the hard limit", func(t *testing.T) {
		e, old := setup(t, nil)
		e.advance(placeWait)
		e.reconcile()
		e.startAgain(old)
		end := e.now.Add(5 * 24 * time.Hour) // the limit is now
		e.setMeta(old, map[string]string{MetaCreatedAt: end.Add(-60 * 24 * time.Hour).UTC().Format(time.RFC3339),
			bootstrap.MetaCertExpires: end.UTC().Format(time.RFC3339)})
		e.play(12, 5*time.Minute, nil)
		if e.hasNode(old) || len(e.instances()) != 3 {
			t.Fatalf("node there %t, instances %v", e.hasNode(old), e.instanceIDs())
		}
	})
	t.Run("the new node comes later", func(t *testing.T) {
		e, old := setup(t, map[string]any{"rolling": map[string]any{"max_surge": 0}})
		if e.hasNode(old) {
			t.Fatalf("the node stays: %+v", e.status()["rollout"])
		}
	})
}
