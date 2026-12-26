// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bacanoo-io/norca-platform/nodescaler/bootstrap"
	"github.com/bacanoo-io/norca/norca/api"
)

// blockedWith returns the condition when it is True and its message has all the texts.
func (e *env) blockedWith(name string, texts ...string) map[string]any {
	e.t.Helper()
	c := conditionOf(e.status(), name)
	msg, _ := c["message"].(string)
	if c["status"] != "True" || slices.ContainsFunc(texts, func(s string) bool { return !strings.Contains(msg, s) }) {
		e.t.Fatalf("%s without %q: %+v", name, texts, c)
	}
	return c
}

func (e *env) allocsOf(id string, list []NodeAlloc) {
	e.nodes.mu.Lock()
	defer e.nodes.mu.Unlock()
	e.nodes.detail(id).Allocs = list
}

// markDeleted deletes the group; its finalizer keeps it.
func (e *env) markDeleted() {
	e.t.Helper()
	e.backend.RemoveObject(NodeGroupKind, "", "workers-dc1")
	g := e.backend.GetObject(NodeGroupKind, "", "workers-dc1")
	if g == nil || g.DeletionTime == 0 {
		e.t.Fatal("the group is not kept by the finalizer")
	}
	e.now = time.Unix(0, g.DeletionTime)
	e.advance(0)
}

// askingRoll is a group of 3 nodes whose first one is marked and runs web, which has no
// other place, and whose new node is ready.
func askingRoll(t *testing.T) (*env, string) {
	t.Helper()
	e := rollEnv(t, 3, nil)
	e.nodes.plans, e.nodes.noPlace = true, map[string]bool{"web": true}
	old := e.firstNode()
	e.setMeta(old, map[string]string{MetaReplace: "true"})
	e.allocsOf(old, allocs("web", 1))
	e.reconcile()
	if len(e.nodes.asked) != 0 {
		t.Fatalf("asked before the new node was ready: %v", e.nodes.asked)
	}
	e.joinAll(nil)
	e.reconcile()
	return e, old
}

func TestRollout_AsksBeforeTheDrain(t *testing.T) {
	t.Run("no other place", func(t *testing.T) {
		e, old := askingRoll(t)
		if len(e.nodes.drains) != 0 || len(e.rollout().Replacing) != 1 {
			t.Fatalf("drains %v, rollout %+v", e.nodes.drains, e.status()["rollout"])
		}
		e.advance(placeWait)
		e.reconcile()
		if c := e.blockedWith(CondRollBlocked, old, "web-a", "memory on 2 nodes"); c["reason"] != reasonNoPlace {
			t.Fatalf("RollBlocked: %+v", c)
		}
		if !e.eligible(old) || len(e.rollout().Replacing) != 0 || e.rollout().Backoff.Vetoes != 1 {
			t.Fatalf("eligible %t, rollout %+v", e.eligible(old), e.status()["rollout"])
		}

		// Two days: the new node goes again, no other is bought, the work runs on.
		_, seen := e.play(96, 30*time.Minute, nil)
		if !e.hasNode(old) || len(e.instances()) != 3 || len(seen) != 4 || slices.Contains(e.nodes.drains, old) {
			t.Fatalf("node there %t, instances %v, %d in all, drains %v", e.hasNode(old), e.instanceIDs(), len(seen), e.nodes.drains)
		}
		e.blockedWith(CondRollBlocked, old, "web-a")

		// A place comes up: the node is replaced.
		e.nodes.noPlace = nil
		e.play(20, 30*time.Minute, nil)
		if c := conditionOf(e.status(), CondRollBlocked); e.hasNode(old) || c["status"] != "False" || len(e.instances()) != 3 {
			t.Fatalf("node there %t, instances %v, RollBlocked %+v", e.hasNode(old), e.instanceIDs(), c)
		}
	})
	t.Run("the new node is the place a little later", func(t *testing.T) {
		e, old := askingRoll(t)
		e.nodes.noPlace = nil
		e.advance(15 * time.Second)
		e.reconcile()
		if !slices.Equal(e.nodes.drains, []string{old}) {
			t.Fatalf("drains: %v", e.nodes.drains)
		}
	})
	t.Run("work in a namespace the operator may not read", func(t *testing.T) {
		e, old := askingRoll(t)
		e.nodes.unread = map[string]bool{"web": true}
		e.advance(placeWait)
		e.reconcile()
		e.blockedWith(CondRollBlocked, old, "1 in namespaces the operator may not read")
		e.play(10, 30*time.Minute, nil)
		e.blockedWith(CondRollBlocked, old)
		if slices.Contains(e.nodes.drains, old) {
			t.Fatalf("drains: %v", e.nodes.drains)
		}
	})
	t.Run("the hard limit", func(t *testing.T) {
		e, old := askingRoll(t)
		e.advance(placeWait)
		e.reconcile()
		end := e.now.Add(5 * 24 * time.Hour) // the limit is now
		e.setMeta(old, map[string]string{MetaCreatedAt: end.Add(-60 * 24 * time.Hour).UTC().Format(time.RFC3339),
			bootstrap.MetaCertExpires: end.UTC().Format(time.RFC3339)})
		e.play(12, 5*time.Minute, nil)
		if e.hasNode(old) || len(e.instances()) != 3 {
			t.Fatalf("node there %t, instances %v", e.hasNode(old), e.instanceIDs())
		}
	})
	t.Run("a place that is lost after the answer", func(t *testing.T) {
		e, old := askingRoll(t)
		e.nodes.noPlace = nil
		e.advance(time.Second)
		e.reconcile()
		e.stopWork(old, allocs("web", 1))
		e.advance(placeWait)
		e.reconcile()
		if c := e.blockedWith(CondRollBlocked, old, "web-a"); !e.hasNode(old) || !e.eligible(old) || c["reason"] != reasonDrainStuck {
			t.Fatalf("node there %t, eligible %t, RollBlocked %+v", e.hasNode(old), e.eligible(old), c)
		}
		// The work starts on the node again, and the servers know no other place now.
		e.startAgain(old)
		e.nodes.noPlace = map[string]bool{"web": true}
		e.play(48, 30*time.Minute, nil)
		e.blockedWith(CondRollBlocked, "is not drained")
		if n := len(slices.DeleteFunc(slices.Clone(e.nodes.drains), func(id string) bool { return id != old })); n != 1 {
			t.Fatalf("%d drains of the node", n)
		}
	})
}

// A new leader has not heard of the nodes that would take the work, for longer than drainGrace:
// the leader can wait longer for their first heartbeats. The rollout waits for the answer and does not back off. What
// comes after it, an error here, has its whole time.
func TestAsking_LeaderHasNotHeardOfNodes(t *testing.T) {
	e, old := askingRoll(t)
	e.nodes.noPlace = nil
	e.nodes.unheard = 2
	for range 20 {
		e.advance(time.Minute)
		e.reconcile()
		if len(e.nodes.drains) != 0 || len(e.rollout().Replacing) != 1 {
			t.Fatalf("drains %v, rollout %+v", e.nodes.drains, e.status()["rollout"])
		}
	}
	if c := conditionOf(e.status(), CondRolling); !strings.Contains(fmt.Sprint(c["message"]), "has not heard") {
		t.Fatalf("condition %v", c)
	}
	e.nodes.unheard, e.nodes.planErr = 0, errors.New("no answer")
	e.advance(drainGrace - time.Second)
	e.reconcile()
	if len(e.rollout().Replacing) != 1 {
		t.Fatalf("rollout %+v", e.status()["rollout"])
	}
	e.nodes.planErr = nil
	e.reconcile()
	if !slices.Equal(e.nodes.drains, []string{old}) {
		t.Fatalf("drains %v", e.nodes.drains)
	}
}

// An error or an answer that is not complete does not let a node go.
func TestAskingFails(t *testing.T) {
	fail := map[string]func(*fakeNodes){
		"an error":               func(f *fakeNodes) { f.planErr = errors.New("too many requests") },
		"an answer not complete": func(f *fakeNodes) { f.unchecked = 3 },
	}
	for name, set := range fail {
		t.Run("replacement, "+name, func(t *testing.T) {
			e, old := askingRoll(t)
			e.nodes.noPlace = nil
			set(e.nodes)
			for range 4 {
				e.advance(time.Minute)
				e.reconcile()
			}
			if len(e.nodes.drains) != 0 || len(e.rollout().Replacing) != 1 {
				t.Fatalf("drains %v, rollout %+v", e.nodes.drains, e.status()["rollout"])
			}
			e.advance(drainGrace)
			e.reconcile()
			if ro := e.rollout(); len(e.nodes.drains) != 0 || !e.eligible(old) || ro.Backoff.Reason != "DrainNotChecked" {
				t.Fatalf("drains %v, rollout %+v", e.nodes.drains, e.status()["rollout"])
			}
		})
		t.Run("scale down, "+name, func(t *testing.T) {
			e, _ := grown(t, 3, nil)
			e.nodes.plans = true
			set(e.nodes)
			e.putGroup(2, nil)
			e.reconcile()
			if len(e.nodes.drains) != 0 || len(e.nodes.asked) != 1 || len(e.eventsOf("ScaleDownFailed")) == 0 {
				t.Fatalf("drains %v, asked %v", e.nodes.drains, e.nodes.asked)
			}
			e.nodes.planErr, e.nodes.unchecked = nil, 0
			e.advance(time.Minute)
			e.reconcile()
			if len(e.nodes.drains) != 1 {
				t.Fatalf("drains %v", e.nodes.drains)
			}
		})
		t.Run("deletion, "+name, func(t *testing.T) {
			e, insts := grown(t, 2, nil)
			e.nodes.plans = true
			set(e.nodes)
			e.markDeleted()
			e.reconcile()
			if len(e.nodes.drains) != 0 || len(e.instances()) != len(insts) {
				t.Fatalf("drains %v, instances %v", e.nodes.drains, e.instanceIDs())
			}
		})
	}
}

// tooMany is the answer of a server that makes other plans.
func tooMany(t *testing.T) error {
	t.Helper()
	_, err := planAnswer(t, 429, `the server makes 2 drain plans already, try again later`).DrainPlan(t.Context(), "n1")
	if err == nil {
		t.Fatal("no error")
	}
	return err
}

// A server that is busy will answer: the replacement waits for it, with one event.
func TestRollout_WaitsForABusyServer(t *testing.T) {
	e, old := askingRoll(t)
	e.nodes.noPlace, e.nodes.planErr = nil, tooMany(t)
	for range 60 {
		e.advance(time.Minute)
		e.reconcile()
	}
	if ro := e.rollout(); len(e.nodes.drains) != 0 || len(ro.Replacing) != 1 || ro.Backoff.Vetoes != 0 {
		t.Fatalf("drains %v, rollout %+v", e.nodes.drains, e.status()["rollout"])
	}
	if n := len(e.eventsOf("ReplacementFailed")); n != 1 {
		t.Fatalf("%d events", n)
	}
	e.nodes.planErr = nil
	e.advance(time.Minute)
	e.reconcile()
	if !slices.Equal(e.nodes.drains, []string{old}) {
		t.Fatalf("drains %v", e.nodes.drains)
	}

	// The hard limit ends the waiting too.
	e, old = askingRoll(t)
	e.nodes.planErr = tooMany(t)
	e.advance(time.Minute)
	e.reconcile()
	doc := e.status()
	doc["rollout"].(map[string]any)["replacing"].([]any)[0].(map[string]any)["expires"] = e.now.UTC().Format(time.RFC3339)
	e.setStatus(doc)
	e.reconcile()
	if !slices.Equal(e.nodes.drains, []string{old}) {
		t.Fatalf("drains at the hard limit %v", e.nodes.drains)
	}
}

// severalAtATime is a group of 3 nodes, two of which are replaced at the same time. Both
// run web, and there is one place for it.
func severalAtATime(t *testing.T, setup func(e *env, ids []string)) (*env, []string) {
	t.Helper()
	e := rollEnv(t, 3, map[string]any{"rolling": map[string]any{"max_unavailable": 2, "max_surge": 2}})
	e.nodes.plans, e.nodes.places = true, map[string]int{"web": 1}
	ids := e.nodeIDs()[:2]
	for _, id := range ids {
		e.setMeta(id, map[string]string{MetaReplace: "true"})
		e.allocsOf(id, allocs("web", 1))
	}
	if setup != nil {
		setup(e, ids)
	}
	e.reconcile()
	if n := len(e.rollout().Replacing); n != 2 {
		t.Fatalf("%d replacements", n)
	}
	e.joinAll(nil)
	e.reconcile()
	return e, ids
}

// Two nodes go at the same time, and there is one place: the first one is drained before
// the servers are asked for the second, whose work runs on.
func TestRollout_SeveralAtATime(t *testing.T) {
	t.Run("drained at once", func(t *testing.T) {
		e, ids := severalAtATime(t, nil)
		if !slices.Equal(e.nodes.asked, ids) || !slices.Equal(e.nodes.drains, ids[:1]) {
			t.Fatalf("asked %v, drains %v", e.nodes.asked, e.nodes.drains)
		}
		e.advance(placeWait)
		e.reconcile()
		e.blockedWith(CondRollBlocked, ids[1], "web-a")
		if !e.eligible(ids[1]) || !slices.Equal(e.nodes.drains, ids[:1]) {
			t.Fatalf("eligible %t, drains %v", e.eligible(ids[1]), e.nodes.drains)
		}
	})
	t.Run("behind a load balancer", func(t *testing.T) {
		// The servers see the mark of the first node some seconds later.
		e, ids := severalAtATime(t, func(e *env, ids []string) {
			e.nodes.lateMeta = true
			for _, id := range ids {
				e.edgeNode(id, time.Minute)
			}
			e.nodes.places = map[string]int{"traefik": 1}
		})
		for range 3 {
			e.advance(leaveCheck)
			e.reconcile()
		}
		if slices.Contains(e.nodes.asked, ids[1]) || len(e.nodes.drains) != 0 {
			t.Fatalf("asked %v, drains %v", e.nodes.asked, e.nodes.drains)
		}
		e.nodes.reportMeta()
		e.lbLeaving("default", "web", ids...)
		for range 20 {
			e.advance(leaveCheck)
			e.reconcile()
		}
		if !slices.Equal(e.nodes.drains, ids[:1]) || !e.eligible(ids[1]) || e.meta(ids[1])[MetaLeaving] != "" {
			t.Fatalf("drains %v, eligible %t, meta %v", e.nodes.drains, e.eligible(ids[1]), e.meta(ids[1]))
		}
	})
}

// A person lowers the replicas and no node may go: the work runs on at every try.
func TestScaleDown_AsksBeforeTheDrain(t *testing.T) {
	e, insts := grown(t, 3, nil)
	e.nodes.plans, e.nodes.noPlace = true, map[string]bool{"web": true}
	for _, inst := range insts {
		e.allocsOf("node-"+inst.Name, allocs("web", 1))
	}
	e.putGroup(2, nil)
	e.reconcile()
	e.blockedWith(CondScaleDownBlocked, insts[0].Name, insts[1].Name, insts[2].Name, "web-a", "memory on 2 nodes")
	for range 48 {
		e.advance(30 * time.Minute)
		e.reconcile()
	}
	if len(e.nodes.drains) != 0 || len(e.instances()) != 3 {
		t.Fatalf("drains %v, instances %v", e.nodes.drains, e.instanceIDs())
	}
	// One node may go now, and it is not the first of the order.
	e.allocsOf("node-"+insts[2].Name, allocs("api", 5))
	e.advance(vetoMax)
	e.reconcile()
	if want := []string{"node-" + insts[2].Name}; !slices.Equal(e.nodes.drains, want) {
		t.Fatalf("drains %v, want %v", e.nodes.drains, want)
	}
}

// Only some nodes are asked for at a time, others at the next try.
func TestScaleDown_AsksForAFewNodes(t *testing.T) {
	e := newEnvMax(t, "", 7)
	e.putGroup(7, map[string]any{"enforce": true})
	e.reconcile()
	e.joinAll(nil)
	e.reconcile()
	ids := e.nodeIDs()
	if len(ids) != 7 {
		t.Fatalf("nodes: %v", ids)
	}
	e.nodes.plans, e.nodes.noPlace = true, map[string]bool{"web": true}
	for _, id := range ids {
		e.allocsOf(id, allocs("web", 1))
	}
	last := ids[len(ids)-1]
	e.allocsOf(last, allocs("api", 1))
	e.putGroup(6, map[string]any{"enforce": true})
	e.reconcile()
	if len(e.nodes.asked) != maxPlans || len(e.nodes.drains) != 0 {
		t.Fatalf("asked for %v, drains %v", e.nodes.asked, e.nodes.drains)
	}
	e.blockedWith(CondScaleDownBlocked, "2 more nodes")
	e.advance(vetoMax)
	e.reconcile()
	if !slices.Equal(e.nodes.drains, []string{last}) {
		t.Fatalf("asked for %v, drains %v, want %s", e.nodes.asked, e.nodes.drains, last)
	}
}

// Servers without the question: a list for the scale that is too old lets no node go.
func TestScaleDown_OldListWithoutAnAnswer(t *testing.T) {
	e, insts := grown(t, 2, nil)
	e.letGo(1, e.now.Add(-11*time.Minute), "node-"+insts[1].Name)
	e.putGroup(1, nil)
	e.reconcile()
	if len(e.nodes.drains) != 0 {
		t.Fatalf("drains %v", e.nodes.drains)
	}
	e.blockedWith(CondScaleDownBlocked, "too old")
}

func TestDeletion_AsksBeforeTheDrain(t *testing.T) {
	setup := func(t *testing.T) (*env, string, string) {
		e, insts := grown(t, 2, nil)
		e.nodes.plans, e.nodes.noPlace = true, map[string]bool{"web": true}
		stuck, free := "node-"+insts[0].Name, "node-"+insts[1].Name
		e.allocsOf(stuck, allocs("web", 1))
		e.allocsOf(free, allocs("api", 1))
		return e, stuck, free
	}
	t.Run("work without another place runs on", func(t *testing.T) {
		e, stuck, free := setup(t)
		e.markDeleted()
		e.reconcile()
		if !slices.Equal(e.nodes.drains, []string{free}) || e.eligible(stuck) || e.eligible(free) {
			t.Fatalf("drains %v, eligible %t %t", e.nodes.drains, e.eligible(stuck), e.eligible(free))
		}
		e.nodes.finishDrain(free)
		for range 10 {
			e.advance(10 * time.Minute)
			e.reconcile()
		}
		if e.hasNode(free) || !e.hasNode(stuck) || slices.Contains(e.nodes.drains, stuck) {
			t.Fatalf("instances %v, drains %v", e.instanceIDs(), e.nodes.drains)
		}
		e.blockedWith(CondDeletionBlocked, strings.TrimPrefix(stuck, "node-"), "web-a")

		// It finds a place.
		e.nodes.noPlace = nil
		e.advance(placeWait)
		e.reconcile()
		e.nodes.finishDrain(stuck)
		e.reconcile()
		if e.hasNode(stuck) {
			t.Fatalf("instances %v, %+v", e.instanceIDs(), e.status()["deletion"])
		}
	})
	t.Run("terminate ends it", func(t *testing.T) {
		e, _, _ := setup(t)
		e.markDeleted()
		e.reconcile()
		e.putGroup(2, map[string]any{"deletion": map[string]any{"policy": "terminate"}})
		e.reconcile()
		if n := len(e.instances()); n != 0 {
			t.Fatalf("%d instances", n)
		}
	})
	t.Run("one place for two nodes behind a load balancer", func(t *testing.T) {
		e, first, second := setup(t)
		e.nodes.lateMeta = true
		e.edgeNode(first, time.Minute)
		e.edgeNode(second, time.Minute)
		e.nodes.places = map[string]int{"traefik": 1}
		e.markDeleted()
		for range 3 {
			e.reconcile()
			e.advance(leaveCheck)
		}
		if slices.Contains(e.nodes.asked, second) {
			t.Fatalf("asked %v before the servers saw the mark", e.nodes.asked)
		}
		e.nodes.reportMeta()
		for range 3 {
			e.reconcile()
			e.advance(leaveCheck)
		}
		// One question for each: the first one leaves on its answer.
		if n := len(e.nodes.asked); n != 2 || len(e.nodes.drains) != 0 {
			t.Fatalf("asked %v, drains %v", e.nodes.asked, e.nodes.drains)
		}
		e.lbLeaving("default", "web", first)
		e.reconcile()
		if !slices.Equal(e.nodes.drains, []string{first}) || e.meta(second)[MetaLeaving] != "" {
			t.Fatalf("drains %v, meta %v", e.nodes.drains, e.meta(second))
		}

		// The second one finds a place hours later, and leaves the load balancers then.
		e.nodes.finishDrain(first)
		e.advance(3 * time.Hour)
		e.reconcile()
		if e.hasEvent("LeaveTimeout") || !slices.Equal(e.nodes.drains, []string{first}) || !slices.Contains(e.nodes.asked[2:], second) {
			t.Fatalf("drains %v, asked %v", e.nodes.drains, e.nodes.asked)
		}
		e.lbLeaving("default", "web", second)
		e.nodes.reportMeta()
		e.reconcile()
		if !slices.Equal(e.nodes.drains, []string{first, second}) {
			t.Fatalf("drains %v", e.nodes.drains)
		}
	})
	// The later node of the list got its yes, and the minute of the earlier one ends before
	// the servers have the mark.
	t.Run("the mark of a later node comes late", func(t *testing.T) {
		e, first, second := setup(t)
		e.nodes.lateMeta = true
		e.edgeNode(first, time.Minute)
		e.edgeNode(second, time.Minute)
		e.nodes.places = map[string]int{"traefik": 0}
		e.markDeleted()
		e.reconcile()
		doc := e.status()
		held := doc["deletion"].(map[string]any)["notDrained"].(map[string]any)
		held[first].(map[string]any)["asked"] = e.now.Add(10 * time.Second).UTC().Format(time.RFC3339)
		held[second].(map[string]any)["asked"] = e.now.UTC().Format(time.RFC3339)
		e.setStatus(doc)
		e.nodes.places = map[string]int{"traefik": 1}
		e.nodes.asked = nil
		e.advance(placeWait)
		for range 3 {
			e.reconcile()
			e.advance(10 * time.Second)
		}
		if !slices.Equal(e.nodes.asked, []string{second}) {
			t.Fatalf("asked %v before the servers saw the mark", e.nodes.asked)
		}
		e.nodes.reportMeta()
		e.reconcile()
		if !slices.Equal(e.nodes.asked, []string{second, first}) || e.meta(first)[MetaLeaving] != "" || len(e.nodes.drains) != 0 {
			t.Fatalf("asked %v, meta %v, drains %v", e.nodes.asked, e.meta(first), e.nodes.drains)
		}
	})
	t.Run("a node that was drained and given back before", func(t *testing.T) {
		e, stuck, _ := setup(t)
		e.nodes.mu.Lock()
		d := e.nodes.detail(stuck)
		d.LastDrain, d.DrainEnded = "complete", e.now.Add(-time.Hour)
		e.nodes.mu.Unlock()
		e.markDeleted()
		for range 3 {
			e.reconcile()
			e.advance(placeWait)
		}
		if slices.Contains(e.nodes.drains, stuck) || e.eligible(stuck) || !e.hasNode(stuck) {
			t.Fatalf("drains %v, eligible %t", e.nodes.drains, e.eligible(stuck))
		}
		e.nodes.noPlace = nil
		e.reconcile()
		if !slices.Contains(e.nodes.drains, stuck) {
			t.Fatalf("drains %v, %+v", e.nodes.drains, e.status()["deletion"])
		}
	})
}

// planAnswer reads the nodes from a server that answers the question for n1.
func planAnswer(t *testing.T, code int, body string) *APINodes {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/v1/node/n1/drain/plan" || req.Method != http.MethodGet {
			t.Errorf("%s %s", req.Method, req.URL.Path)
		}
		w.WriteHeader(code)
		_, _ = fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	client, err := api.NewClient(&api.Config{Address: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &APINodes{Client: client}
}

func TestAPINodes_DrainPlan(t *testing.T) {
	answer := func(code int, body string) *APINodes { return planAnswer(t, code, body) }
	plan, err := answer(200, `{"NodeID":"n1","Unplaced":[{"ID":"a","Name":"web.g[0]","Namespace":"default","JobID":"web",
		"TaskGroup":"g","Kind":"no_place","Reason":"memory","Nodes":2},{"ID":"b","JobID":"db","Kind":"version_held"}],
		"Hidden":{"no_place":2,"version_held":1},"Unchecked":4,"Unheard":1}`).DrainPlan(t.Context(), "n1")
	if err != nil {
		t.Fatal(err)
	}
	want := NodeAlloc{ID: "a", Namespace: "default", JobID: "web", Group: "g", Name: "web.g[0]"}
	if len(plan.Unplaced) != 2 || plan.Unplaced[0] != (PlannedAlloc{want, "memory on 2 nodes"}) || plan.Hidden != 3 || plan.Unchecked != 4 || plan.Unheard != 1 ||
		plan.why() != "memory on 2 nodes, its job waits for a promotion or an approval" {
		t.Fatalf("plan: %+v", plan)
	}

	for _, tc := range []struct {
		code int
		body string
		want error // nil for another error
	}{
		{500, `rpc error: index error: UUID must be 36 characters`, ErrNoDrainPlan},
		{500, `rpc error: rpc: can't find method Node.DrainPlan`, ErrNoDrainPlan},
		{404, `Unknown node "n1"`, ErrNodeNotFound},
		{429, `the server makes 2 drain plans already, try again later`, nil},
		{403, `Permission denied`, nil},
		{500, `No cluster leader`, nil},
	} {
		_, err := answer(tc.code, tc.body).DrainPlan(t.Context(), "n1")
		if err == nil || tc.want != nil && !errors.Is(err, tc.want) ||
			tc.want == nil && (errors.Is(err, ErrNoDrainPlan) || errors.Is(err, ErrNodeNotFound)) {
			t.Errorf("%d %s: %v", tc.code, tc.body, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := answer(200, `{}`).DrainPlan(ctx, "n1"); err == nil || errors.Is(err, ErrNoDrainPlan) {
		t.Errorf("canceled: %v", err)
	}
}
