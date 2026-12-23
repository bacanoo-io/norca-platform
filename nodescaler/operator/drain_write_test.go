// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/bacanoo-io/norca/norca/controller"
)

// drainWays are the three ways to drain a node: each returns an env in which the next look
// starts the drain.
var drainWays = []struct {
	name  string
	setup func(t *testing.T) *env
}{
	{"scale down", func(t *testing.T) *env {
		e, _ := grown(t, 3, nil)
		e.putGroup(2, nil)
		return e
	}},
	{"replacement", func(t *testing.T) *env {
		e := rollEnv(t, 3, nil)
		e.setMeta(e.firstNode(), map[string]string{MetaReplace: "true"})
		e.reconcile()
		e.joinAll(nil)
		return e
	}},
	{"deletion", func(t *testing.T) *env {
		e, _ := deletionEnv(t, nil)
		return e
	}},
}

func (e *env) look() { _, _ = e.r.Reconcile(e.t.Context(), controller.ObjectKey{Name: "workers-dc1"}) }

// The status is written before a drain starts. When that write is lost there is no drain,
// and the next look starts it.
func TestDrain_StartsWhenItIsWrittenDown(t *testing.T) {
	for _, way := range drainWays {
		t.Run(way.name, func(t *testing.T) {
			e := way.setup(t)
			e.backend.FailNext("UpdateObjectStatus", errors.New("the leader is gone"))
			e.look()
			if len(e.nodes.drains) != 0 {
				t.Fatalf("drains %v", e.nodes.drains)
			}
			e.advance(time.Minute)
			e.reconcile()
			if len(e.nodes.drains) != 1 {
				t.Fatalf("drains %v, status %v", e.nodes.drains, e.status())
			}
		})
	}
}

// The status write after the start of a drain is lost, and the drain ends before the next
// look: the same drain goes on, so what it stopped is seen, and what was kept is there.
func TestDrain_IsNotStartedAgain(t *testing.T) {
	for _, way := range drainWays {
		for _, hasPlace := range []bool{false, true} {
			name := way.name + ", its work has no place"
			if hasPlace {
				name = way.name + ", its work has a place"
			}
			t.Run(name, func(t *testing.T) {
				e := way.setup(t)
				e.nodes.onDrain = func() { e.backend.FailNext("UpdateObjectStatus", errors.New("the leader is gone")) }
				e.look()
				e.nodes.onDrain = nil
				if len(e.nodes.drains) != 1 {
					t.Fatalf("drains %v", e.nodes.drains)
				}
				first, n := e.nodes.drains[0], len(e.instances())
				e.stopWork(first, allocs("web", 1))
				if hasPlace {
					e.nodes.unplaced = nil
				}
				e.look()
				if !slices.Equal(e.nodes.drains, []string{first}) {
					t.Fatalf("drains %v", e.nodes.drains)
				}
				for range 4 {
					e.advance(10 * time.Second)
					e.look()
				}
				if want := map[bool]int{false: n, true: n - 1}[hasPlace]; len(e.instances()) != want {
					t.Fatalf("%d instances of %d, status %v", len(e.instances()), n, e.status())
				}
			})
		}
	}
	t.Run("the scale is raised again", func(t *testing.T) {
		e := drainWays[0].setup(t)
		e.nodes.onDrain = func() { e.backend.FailNext("UpdateObjectStatus", errors.New("the leader is gone")) }
		e.look()
		e.putGroup(3, nil)
		e.reconcile()
		if id := e.nodes.drains[0]; !e.eligible(id) || e.nodes.detail(id).Draining || len(e.instances()) != 3 {
			t.Fatalf("detail %+v, %d instances", e.nodes.detail(id), len(e.instances()))
		}
	})
}

// The drain starts, but its answer is lost: the operator knows the node all the same.
func TestDrain_ItsAnswerIsLost(t *testing.T) {
	for _, way := range drainWays {
		t.Run(way.name, func(t *testing.T) {
			e := way.setup(t)
			e.nodes.drainErr = errors.New("no answer")
			e.look()
			e.nodes.drainErr = nil
			first, n := e.nodes.drains[0], len(e.instances())
			e.stopWork(first, allocs("web", 1)) // it has no place
			for range 4 {
				e.advance(10 * time.Second)
				e.look()
			}
			if !slices.Equal(e.nodes.drains, []string{first}) || len(e.instances()) != n {
				t.Fatalf("drains %v, %d instances of %d, status %v", e.nodes.drains, len(e.instances()), n, e.status())
			}
		})
	}
	t.Run("the scale is raised again", func(t *testing.T) {
		e := drainWays[0].setup(t)
		e.nodes.drainErr = errors.New("no answer")
		e.look()
		e.nodes.drainErr = nil
		e.putGroup(3, nil)
		e.reconcile()
		if id := e.nodes.drains[0]; !e.eligible(id) || e.nodes.detail(id).Draining || len(e.instances()) != 3 {
			t.Fatalf("detail %+v, %d instances", e.nodes.detail(id), len(e.instances()))
		}
	})
}
