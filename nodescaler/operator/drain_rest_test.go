// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"strings"
	"testing"
	"time"

	"github.com/bacanoo-io/norca-platform/nodescaler/bootstrap"
)

// The agents of system jobs are told to stop when the rest of the drain is done. The
// instance waits until they have stopped, up to drain_deadline and drainGrace from the
// start of the drain: a node that does not answer does not say that they have.
func TestDrain_WaitsUntilNothingRuns(t *testing.T) {
	const most = 15*time.Minute + drainGrace
	agent := allocs("agent", 1)
	for _, tc := range []struct {
		name string
		// setup begins a drain and returns its node.
		setup func(t *testing.T) (*env, string)
	}{
		{"scale down", func(t *testing.T) (*env, string) {
			e, _ := grown(t, 2, nil)
			e.putGroup(1, nil)
			e.reconcile()
			return e, e.nodes.drains[0]
		}},
		{"replacement", func(t *testing.T) (*env, string) {
			e := rollEnv(t, 3, nil)
			old := e.firstNode()
			e.setMeta(old, map[string]string{MetaReplace: "true"})
			e.reconcile()
			e.joinAll(nil)
			e.reconcile()
			return e, old
		}},
		{"deletion", func(t *testing.T) (*env, string) {
			e, _ := deletionEnv(t, nil)
			e.reconcile()
			return e, "n1"
		}},
	} {
		// end is the end of the drain, 2 minutes after its start.
		end := func(t *testing.T) (*env, string, int) {
			e, id := tc.setup(t)
			n := len(e.instances())
			started := e.now
			e.advance(2 * time.Minute)
			e.leaveWork(id, nil)
			e.nodes.mu.Lock()
			d := e.nodes.detail(id)
			d.DrainStarted, d.Rest = started, agent
			e.nodes.mu.Unlock()
			e.reconcile()
			if len(e.instances()) != n {
				t.Fatal("the instance went while an agent was stopping")
			}
			return e, id, n
		}
		t.Run(tc.name+", it stops", func(t *testing.T) {
			e, id, n := end(t)
			e.nodes.mu.Lock()
			e.nodes.detail(id).Rest = nil
			e.nodes.mu.Unlock()
			e.reconcile()
			if len(e.instances()) != n-1 {
				t.Fatalf("%d instances, status %v", len(e.instances()), e.status())
			}
		})
		t.Run(tc.name+", nobody says that it stopped", func(t *testing.T) {
			e, _, n := end(t)
			e.advance(most - 2*time.Minute - time.Second)
			e.reconcile()
			if len(e.instances()) != n {
				t.Fatal("the instance went before the end of the wait")
			}
			e.advance(time.Second)
			e.reconcile()
			if len(e.instances()) != n-1 {
				t.Fatalf("%d instances, status %v", len(e.instances()), e.status())
			}
		})
	}
	t.Run("a deletion says what it waits for", func(t *testing.T) {
		e, _ := deletionEnv(t, nil)
		e.reconcile()
		e.leaveWork("n1", nil)
		e.nodes.mu.Lock()
		d := e.nodes.detail("n1")
		d.DrainStarted, d.Rest = e.now, agent
		e.nodes.mu.Unlock()
		e.reconcile()
		waiting, _ := e.status()["deletion"].(map[string]any)["waiting"].([]any)
		if len(waiting) != 1 || !strings.Contains(waiting[0].(string), "agent-a") {
			t.Fatalf("waiting %v", waiting)
		}
	})
	t.Run("the hard limit of a node ends the wait", func(t *testing.T) {
		e := rollEnv(t, 3, nil)
		old := e.firstNode()
		started := e.now
		end := started.Add(10*time.Minute + 5*24*time.Hour) // of its certificate; the limit is a twelfth of its life earlier
		e.setMeta(old, map[string]string{MetaReplace: "true", MetaCreatedAt: end.Add(-60 * 24 * time.Hour).UTC().Format(time.RFC3339),
			bootstrap.MetaCertExpires: end.UTC().Format(time.RFC3339)})
		e.reconcile()
		e.joinAll(nil)
		e.reconcile()
		e.advance(9 * time.Minute)
		e.leaveWork(old, nil)
		e.nodes.mu.Lock()
		d := e.nodes.detail(old)
		d.DrainStarted, d.Rest = started, agent
		e.nodes.mu.Unlock()
		e.reconcile()
		if len(e.instances()) != 4 {
			t.Fatalf("%d instances before the limit", len(e.instances()))
		}
		e.advance(time.Minute)
		e.reconcile()
		if len(e.instances()) != 3 {
			t.Fatalf("%d instances after the limit, rollout %v", len(e.instances()), e.status()["rollout"])
		}
	})
}

// A node that gets empty by itself is not waited for without an end: an allocation that was
// told to stop has the time of a whole drain, from then on. Rolling names it.
func TestRollout_EmptyingHasALimit(t *testing.T) {
	const most = 15*time.Minute + drainGrace
	e := rollEnv(t, 1, map[string]any{"rolling": map[string]any{"max_node_age": "10d", "jitter": "0%"}})
	old := e.firstNode()
	e.setMeta(old, map[string]string{MetaCreatedAt: e.now.Add(-11 * 24 * time.Hour).Format(time.RFC3339)})
	e.nodes.mu.Lock()
	e.nodes.detail(old).Allocs = allocs("web", 1)
	e.nodes.mu.Unlock()
	e.reconcile()
	e.joinAll(nil)
	pass := func(d time.Duration) {
		e.advance(d)
		e.registerProvider(e.now, "")
		e.reconcile()
	}
	pass(0)
	pass(5 * time.Hour)
	if got := conditionOf(e.status(), CondRolling)["message"].(string); !strings.Contains(got, "emptying, waiting for 1 allocations to end: web-a of job web") {
		t.Fatalf("Rolling: %s", got)
	}
	e.nodes.mu.Lock()
	d := e.nodes.detail(old)
	d.Rest, d.Allocs = d.Allocs, nil
	d.Rest[0].Told = e.now
	e.nodes.mu.Unlock()
	pass(most - time.Second)
	if len(e.instances()) != 2 {
		t.Fatal("the instance went before the end of the wait")
	}
	pass(time.Second)
	if len(e.instances()) != 1 {
		t.Fatalf("%d instances, rollout %v", len(e.instances()), e.status()["rollout"])
	}
}
