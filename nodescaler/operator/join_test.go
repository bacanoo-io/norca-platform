// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// advance moves the clock; the provider keeps its heartbeat, as a live one
// does.
func (e *env) advance(d time.Duration) {
	e.now = e.now.Add(d)
	e.registerProvider(e.now, "")
}

// eventCount counts the events of the group with the reason.
func (e *env) eventCount(reason string) int {
	n := 0
	for _, ev := range e.backend.ObjectEvents(NodeGroupKind, "", "workers-dc1") {
		if ev.Reason == reason {
			n += max(ev.Count, 1)
		}
	}
	return n
}

func joinFailures(st map[string]any) float64 {
	m, _ := st["join"].(map[string]any)
	v, _ := m["failures"].(float64)
	return v
}

func TestJoin_DeadlineDeletesAndAsksAgain(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, nil)
	e.reconcile()
	first := e.instances()

	// Within the deadline nothing happens.
	e.advance(4 * time.Minute)
	e.reconcile()
	if n := len(e.instances()); n != 2 {
		t.Fatalf("instances: %d", n)
	}

	// After the deadline (15 minutes) both are deleted, two failures, and two
	// new instances are asked for in a new request.
	e.advance(12 * time.Minute)
	e.reconcile()
	if e.eventCount("JoinTimeout") != 2 {
		t.Fatalf("JoinTimeout events: %d", e.eventCount("JoinTimeout"))
	}
	insts := e.instances()
	if len(insts) != 2 || insts[0].ID == first[0].ID || insts[0].RequestID != "eu/workers-dc1/2" {
		t.Fatalf("instances: %+v", insts)
	}
	st := e.status()
	if joinFailures(st) != 2 {
		t.Fatalf("join: %+v", st["join"])
	}
	if c := conditionOf(st, CondJoinFailing); c["status"] != "False" {
		t.Fatalf("JoinFailing: %+v", c)
	}
}

func TestJoin_FailingStopsAndResumes(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, map[string]any{"join": map[string]any{"max_failures": 2}})
	e.reconcile()
	e.advance(16 * time.Minute)
	e.reconcile()

	// Two failures of two allowed: no instance is asked for.
	if n := len(e.instances()); n != 0 {
		t.Fatalf("instances while failing: %d", n)
	}
	st := e.status()
	if c := conditionOf(st, CondJoinFailing); c["status"] != "True" || c["reason"] != "TooManyFailures" {
		t.Fatalf("JoinFailing: %+v", c)
	}
	if c := conditionOf(st, CondProvisioned); c["status"] != "False" || c["reason"] != CondJoinFailing {
		t.Fatalf("Provisioned: %+v", c)
	}
	if e.eventCount(CondJoinFailing) != 1 {
		t.Fatalf("JoinFailing events: %d", e.eventCount(CondJoinFailing))
	}
	e.reconcile()
	if n := len(e.instances()); n != 0 || e.eventCount(CondJoinFailing) != 1 {
		t.Fatalf("a second look asks again or repeats the event: %d instances", n)
	}

	// A raised resume generation gives the group a new chance.
	e.putGroup(2, map[string]any{"join": map[string]any{"max_failures": 2, "resume_generation": 1}})
	e.reconcile()
	if n := len(e.instances()); n != 2 {
		t.Fatalf("instances after the resume: %d", n)
	}
	if st := e.status(); joinFailures(st) != 0 || conditionOf(st, CondJoinFailing)["status"] != "False" {
		t.Fatalf("after the resume: %+v", st["join"])
	}
}

func TestJoin_NewTemplateResumes(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(1, map[string]any{"join": map[string]any{"max_failures": 1}})
	e.reconcile()
	e.advance(16 * time.Minute)
	e.reconcile()
	if n := len(e.instances()); n != 0 {
		t.Fatalf("instances while failing: %d", n)
	}
	e.putGroup(1, map[string]any{"join": map[string]any{"max_failures": 1},
		"node": map[string]any{"parameters": map[string]any{"image": "norca-worker-4"}}})
	e.reconcile()
	if n := len(e.instances()); n != 1 {
		t.Fatalf("instances with the new template: %d", n)
	}
}

func TestJoin_ANodeThatJoinsEndsTheRow(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, nil)
	e.reconcile()
	insts := e.instances()

	// One times out, one joins.
	e.advance(10 * time.Minute)
	e.nodes.set(Node{ID: "n1", Instance: insts[0].Name, Ready: true})
	e.reconcile()
	if e.eventCount("NodeJoined") != 1 {
		t.Fatalf("NodeJoined events: %d", e.eventCount("NodeJoined"))
	}
	e.advance(6 * time.Minute)
	e.reconcile()
	if st := e.status(); joinFailures(st) != 1 {
		t.Fatalf("join after one timeout: %+v", st["join"])
	}
	// The new one joins: the row ends.
	var fresh string
	for _, inst := range e.instances() {
		if inst.ID != insts[0].ID {
			fresh = inst.Name
		}
	}
	e.nodes.set(Node{ID: "n1", Instance: insts[0].Name, Ready: true}, Node{ID: "n2", Instance: fresh, Ready: true})
	e.reconcile()
	st := e.status()
	if joinFailures(st) != 0 || st["replicas"] != 2.0 || st["joining"] != 0.0 {
		t.Fatalf("status: %+v", st)
	}
	if e.eventCount("NodeJoined") != 2 {
		t.Fatalf("NodeJoined events: %d", e.eventCount("NodeJoined"))
	}
}

// A node registers before it is ready. Until then it is on its way: with neither count the
// autoscaler asks for another one for the same work.
func TestJoin_ANodeThatStartsIsJoining(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, nil)
	e.reconcile()
	insts := e.instances()
	first := Node{ID: "n1", Instance: insts[0].Name, Ready: true}

	e.nodes.set(first, Node{ID: "n2", Instance: insts[1].Name, Starting: true})
	if d := e.reconcile(); d != e.r.cfg.JoinCheck {
		t.Fatalf("a node that starts is not looked at again: %v", d)
	}
	if st := e.status(); st["replicas"] != 1.0 || st["joining"] != 1.0 {
		t.Fatalf("replicas %v joining %v, want 1 and 1", st["replicas"], st["joining"])
	}

	e.nodes.set(first, Node{ID: "n2", Instance: insts[1].Name, Ready: true})
	e.reconcile()
	if st := e.status(); st["replicas"] != 2.0 || st["joining"] != 0.0 {
		t.Fatalf("replicas %v joining %v, want 2 and 0", st["replicas"], st["joining"])
	}

	// One that is down is not on its way.
	e.nodes.set(first, Node{ID: "n2", Instance: insts[1].Name, DownSince: e.now})
	e.reconcile()
	if st := e.status(); st["replicas"] != 1.0 || st["joining"] != 0.0 {
		t.Fatalf("replicas %v joining %v, want 1 and 0", st["replicas"], st["joining"])
	}
}

func TestJoin_SlowNodeNoLongerCounts(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(1, nil)
	e.reconcile()
	if st := e.status(); st["joining"] != 1.0 {
		t.Fatalf("joining: %+v", st["joining"])
	}
	e.advance(6 * time.Minute)
	if d := e.reconcile(); d != e.r.cfg.JoinCheck {
		t.Fatalf("a slow node is not checked again: %v", d)
	}
	st := e.status()
	if st["joining"] != 0.0 {
		t.Fatalf("a slow node still counts: %+v", st["joining"])
	}
	rec := st["nodes"].([]any)[0].(map[string]any)
	if rec["slow"] != true {
		t.Fatalf("record: %+v", rec)
	}
	e.reconcile()
	if e.eventCount("JoinSlow") != 1 {
		t.Fatalf("JoinSlow events: %d", e.eventCount("JoinSlow"))
	}
	// The slow instance is still one of the group: no new one is asked for
	// until the scale is raised (by the autoscaler, which no longer counts
	// it).
	if n := len(e.instances()); n != 1 {
		t.Fatalf("instances: %d", n)
	}
}

func TestJoin_FailedInstanceIsDeleted(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(1, nil)
	e.reconcile()
	id := e.instances()[0].ID
	if !e.mock.Fail("dc1", id, "no_capacity", "the zone is full") {
		t.Fatal("the instance is not there")
	}
	e.reconcile()
	if e.eventCount("InstanceFailed") != 1 {
		t.Fatalf("InstanceFailed events: %d", e.eventCount("InstanceFailed"))
	}
	insts := e.instances()
	if len(insts) != 1 || insts[0].ID == id {
		t.Fatalf("instances: %+v", insts)
	}
	if st := e.status(); joinFailures(st) != 1 {
		t.Fatalf("join: %+v", st["join"])
	}
}

// failJoins lets the instances without a node fail: the provider reports them as failed, or
// their nodes do not join in time.
func (e *env) failJoins(isRefused bool) {
	if !isRefused {
		e.advance(16 * time.Minute)
		return
	}
	nodes := e.nodeIDs()
	for _, inst := range e.instances() {
		if !slices.Contains(nodes, "node-"+inst.Name) {
			e.mock.Fail("dc1", inst.ID, "Quota", "no room")
		}
	}
}

// stopped looks at the group and checks its instances and why it is stopped.
func (e *env) stopped(when string, instances int, reason string) {
	e.t.Helper()
	e.reconcile()
	c := conditionOf(e.status(), CondJoinFailing)
	if n := len(e.instances()); n != instances || c["status"] != "True" || c["reason"] != reason {
		e.t.Fatalf("%s: %d instances, want %d; JoinFailing %+v, want %s", when, n, instances, c, reason)
	}
}

// A group that stopped because its nodes did not join tries one instance join.retry_after
// after the last failure, as often as it takes, also with a new operator. The third one
// joins, and the group gets the rest of its scale.
func TestJoin_TriesOneAgain(t *testing.T) {
	for _, tt := range []struct {
		name string
		join map[string]any
		want time.Duration
	}{
		{"the shortest", map[string]any{"retry_after": "10m"}, 10 * time.Minute},
		{"not set", nil, time.Hour},
		{"a day", map[string]any{"retry_after": "24h"}, 24 * time.Hour},
		{"a day as 1d", map[string]any{"retry_after": "1d"}, 24 * time.Hour},
	} {
		for _, isRefused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/the provider fails them %t", tt.name, isRefused), func(t *testing.T) {
				e := newEnv(t, "")
				extra := map[string]any{"join": map[string]any{"max_failures": 2}}
				maps.Copy(extra["join"].(map[string]any), tt.join)
				e.putGroup(4, extra)
				e.reconcile()
				for i := range 3 {
					e.failJoins(isRefused)
					e.stopped("they failed", 0, "TooManyFailures")
					if got := e.eventCount(CondJoinFailing); got != i+1 {
						t.Fatalf("JoinFailing events: %d, want %d", got, i+1)
					}
					next := e.now.Add(tt.want).Format(time.RFC3339)
					if msg, _ := conditionOf(e.status(), CondJoinFailing)["message"].(string); !strings.Contains(msg, next) {
						t.Fatalf("the condition does not name %s: %s", next, msg)
					}
					e.r = e.newReconciler()
					e.advance(tt.want - time.Minute)
					e.stopped("not yet", 0, "TooManyFailures")
					if d := e.reconcile(); d != time.Minute {
						t.Fatalf("the next look is in %s", d)
					}
					e.advance(time.Minute)
					e.stopped("a try", 1, "WaitingForJoin")
					e.r = e.newReconciler()
					e.advance(4 * time.Minute)
					e.stopped("one only", 1, "WaitingForJoin")
					if got := e.eventCount("JoinRetried"); got != i+1 {
						t.Fatalf("JoinRetried events: %d, want %d", got, i+1)
					}
				}
				e.joinNew()
				e.reconcile()
				st := e.status()
				if c := conditionOf(st, CondJoinFailing); c["status"] != "False" || joinFailures(st) != 0 || len(e.instances()) != 4 {
					t.Fatalf("after the join: %d instances, %+v, %+v", len(e.instances()), c, st["join"])
				}
			})
		}
	}
}

// No instance is tried while another one still joins, however long that takes.
func TestJoin_NoTryBesideAnother(t *testing.T) {
	e := newEnv(t, "")
	extra := map[string]any{"join": map[string]any{"max_failures": 1, "retry_after": "10m", "deadline": "2h"}}
	e.putGroup(2, extra)
	e.reconcile()
	e.mock.Fail("dc1", e.instances()[0].ID, "Quota", "no room")
	e.stopped("one failed", 1, "WaitingForJoin")
	e.advance(time.Hour)
	e.stopped("the other one still joins", 1, "WaitingForJoin")
	e.advance(time.Hour + time.Minute)
	e.stopped("it failed too", 0, "TooManyFailures")
	e.advance(10 * time.Minute)
	e.stopped("a try", 1, "WaitingForJoin")
}

// A try whose machine is gone before its node joined is followed by the next one after
// join.retry_after, not at once.
func TestJoin_TryIsGone(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, map[string]any{"join": map[string]any{"max_failures": 2}})
	e.reconcile()
	e.failJoins(false)
	e.stopped("they failed", 0, "TooManyFailures")
	e.advance(time.Hour)
	e.stopped("a try", 1, "WaitingForJoin")
	e.stopped("listed", 1, "WaitingForJoin")
	if err := e.mock.Delete(t.Context(), "dc1", e.instances()[0].ID); err != nil {
		t.Fatal(err)
	}
	e.stopped("it is gone", 0, "TooManyFailures")
	e.advance(59 * time.Minute)
	e.stopped("not yet", 0, "TooManyFailures")
	e.advance(time.Minute)
	e.stopped("the next", 1, "WaitingForJoin")
}

// A try makes one instance, also when its status is not written or the listing of the
// provider does not show it.
func TestJoin_TryIsMadeOnce(t *testing.T) {
	stoppedEnv := func(t *testing.T) *env {
		e := newEnv(t, "")
		e.putGroup(3, map[string]any{"join": map[string]any{"max_failures": 2}})
		e.reconcile()
		e.failJoins(false)
		e.stopped("they failed", 0, "TooManyFailures")
		e.advance(time.Hour)
		return e
	}
	t.Run("the write of the status is lost", func(t *testing.T) {
		e := stoppedEnv(t)
		status := e.status()
		e.stopped("a try", 1, "WaitingForJoin")
		e.setStatus(status)
		e.stopped("again", 1, "WaitingForJoin")
		if got := e.lag.asked(); len(got) != 2 {
			t.Fatalf("requests %v", got)
		}
		// Its time counts all the same.
		if err := e.mock.Delete(t.Context(), "dc1", e.instances()[0].ID); err != nil {
			t.Fatal(err)
		}
		e.stopped("it is gone", 0, "TooManyFailures")
		e.advance(59 * time.Minute)
		e.stopped("not yet", 0, "TooManyFailures")
		e.advance(time.Minute)
		e.stopped("the next", 1, "WaitingForJoin")
	})
	t.Run("it is not listed", func(t *testing.T) {
		e := stoppedEnv(t)
		e.lag.hide(hideAll)
		e.stopped("a try", 1, "WaitingForJoin")
		e.stopped("not listed yet", 1, "WaitingForJoin")
		for range 19 {
			e.advance(3 * time.Minute)
			e.stopped("not listed", 1, "TooManyFailures")
		}
		if got := e.lag.asked(); len(got) != 2 {
			t.Fatalf("requests %v", got)
		}
		e.advance(3 * time.Minute)
		e.stopped("the same one again", 1, "WaitingForJoin")
		if got := e.lag.asked(); len(got) != 3 || got[1] != got[2] {
			t.Fatalf("requests %v", got)
		}
		e.advance(time.Minute)
		e.lag.hide(nil)
		e.stopped("listed", 1, "WaitingForJoin")
		e.advance(14 * time.Minute)
		e.stopped("15 minutes after the last answer", 1, "WaitingForJoin")
		e.advance(time.Minute)
		e.stopped("too late", 0, "TooManyFailures")
	})
	t.Run("it is gone before it is listed", func(t *testing.T) {
		e := stoppedEnv(t)
		e.lag.hide(hideAll)
		e.stopped("a try", 1, "WaitingForJoin")
		if err := e.mock.Delete(t.Context(), "dc1", e.instances()[0].ID); err != nil {
			t.Fatal(err)
		}
		e.stopped("not listed", 0, "WaitingForJoin")
		e.lag.hide(nil)
		for range 19 {
			e.advance(3 * time.Minute)
			e.reconcile()
			if n := len(e.instances()); n != 0 {
				t.Fatalf("%d instances", n)
			}
		}
		for range 2 { // the time starts anew with the machine that the same request makes
			e.advance(3 * time.Minute)
			e.stopped("the next", 1, "WaitingForJoin")
		}
	})
	t.Run("the provider refuses it", func(t *testing.T) {
		extra := map[string]any{"join": map[string]any{"max_failures": 2}}
		e := repairEnv(t, 1, extra)
		e.putGroup(3, extra)
		e.reconcile()
		e.failJoins(false)
		e.stopped("they failed", 1, "TooManyFailures")
		e.advance(time.Hour)
		e.mock.SetMax("dc1", 1)
		for range 3 {
			e.stopped("refused", 1, "RetryDue")
			e.advance(time.Minute)
		}
		if c := conditionOf(e.status(), CondProvisioned); c["reason"] != "Quota" {
			t.Fatalf("Provisioned: %+v", c)
		}
		e.mock.SetMax("dc1", 5)
		e.stopped("a try", 2, "WaitingForJoin")
	})
}

// The look that deletes the failed try does not write its status. The next try comes after the
// whole time all the same.
func TestJoin_FailureIsNotWritten(t *testing.T) {
	for _, after := range []time.Duration{10 * time.Minute, time.Hour} {
		t.Run(after.String(), func(t *testing.T) {
			e := newEnv(t, "")
			e.putGroup(2, map[string]any{"join": map[string]any{"max_failures": 2, "retry_after": after.String()}})
			e.reconcile()
			e.failJoins(false)
			e.stopped("they failed", 0, "TooManyFailures")
			e.advance(after)
			e.stopped("a try", 1, "WaitingForJoin")
			e.stopped("listed", 1, "WaitingForJoin")
			e.failJoins(false)
			e.backend.FailNext("UpdateObjectStatus", errors.New("the leader is gone"))
			e.look()
			e.stopped("it failed", 0, "TooManyFailures")
			e.advance(after - time.Minute)
			e.stopped("not yet", 0, "TooManyFailures")
			e.advance(time.Minute)
			e.stopped("the next", 1, "WaitingForJoin")
		})
	}
}

// The time of the last failure was written with a clock that was a month ahead. The next try
// comes after one interval from now at most, and so does the next replacement of the repair.
func TestJoin_ClockWasAhead(t *testing.T) {
	const month = 30 * 24 * time.Hour
	e := newEnv(t, "")
	e.putGroup(2, map[string]any{"join": map[string]any{"max_failures": 2}})
	e.reconcile()
	e.advance(month)
	e.stopped("they failed", 0, "TooManyFailures")
	e.advance(-month + 16*time.Minute)
	e.stopped("the clock is right", 0, "TooManyFailures")
	e.advance(59 * time.Minute)
	e.stopped("not yet", 0, "TooManyFailures")
	e.advance(time.Minute)
	e.stopped("a try", 1, "WaitingForJoin")

	e = repairEnv(t, 3, nil)
	e.down(e.nodeIDs()...)
	e.advance(16 * time.Minute)
	e.repairs("the first", 1, reasonTooManyDown)
	made := lastRequest(e.status())
	e.advance(month)
	e.repairs("it failed", 1, reasonReplacementFailed)
	e.advance(-month + 16*time.Minute)
	e.repairs("the clock is right", 1, reasonReplacementFailed)
	e.advance(time.Hour)
	e.repairs("the next", 1, reasonTooManyDown)
	if got := lastRequest(e.status()); got != made+1 {
		t.Fatalf("request %d after %d", got, made)
	}
}

// A stopped group that is not short of its scale says when it may try again, so that the
// autoscaler can raise it. Then it asks for one instance.
func TestJoin_TryWhenTheScaleIsRaised(t *testing.T) {
	e := repairEnv(t, 2, map[string]any{"join": map[string]any{"max_failures": 1}})
	e.putGroup(3, map[string]any{"join": map[string]any{"max_failures": 1}})
	e.reconcile()
	e.failJoins(false)
	e.stopped("it failed", 2, "TooManyFailures")
	e.putGroup(2, map[string]any{"join": map[string]any{"max_failures": 1}})
	e.advance(30 * time.Minute)
	e.stopped("not short", 2, "TooManyFailures")
	e.advance(30 * time.Minute)
	e.stopped("may try again", 2, "RetryDue")
	e.advance(5 * time.Hour)
	e.stopped("nothing is needed", 2, "RetryDue")
	e.putGroup(5, map[string]any{"join": map[string]any{"max_failures": 1}})
	e.stopped("raised", 3, "WaitingForJoin")
	e.joinNew()
	e.reconcile()
	if n := len(e.instances()); n != 5 {
		t.Fatalf("instances after the join: %d", n)
	}
}

// The group and the repair have one instance on trial between them, not one each: while the
// repair has a replacement of its own the group tries none, and the first replacement in a
// stopped group waits for the time of a try.
func TestJoin_TriesAndRepair(t *testing.T) {
	extra := map[string]any{"join": map[string]any{"max_failures": 1, "retry_after": "10m"}}
	e := repairEnv(t, 3, extra)
	nodes := e.nodeIDs()
	e.putGroup(5, extra)
	e.reconcile()
	e.failJoins(false)
	e.stopped("two did not join", 3, "TooManyFailures")

	// All nodes go down for long. The replacement of one is the next try.
	for _, id := range nodes {
		e.nodes.downSince(id, e.now.Add(-time.Hour))
	}
	e.repairs("stopped", 0, reasonNotReplaced)
	e.advance(10 * time.Minute)
	e.repairs("the first replacement", 1, reasonTooManyDown)
	e.stopped("no other one", 3, "TooManyFailures")
	made := lastRequest(e.status())

	// It fails. The next one is made after repair.retry_after, an hour: join.retry_after does
	// not count.
	e.advance(16 * time.Minute)
	e.repairs("it failed", 1, reasonReplacementFailed)
	for range 5 {
		e.advance(11 * time.Minute)
		e.repairs("no try of the group", 1, reasonReplacementFailed)
	}
	if got := lastRequest(e.status()); got != made {
		t.Fatalf("request %d after %d", got, made)
	}
	e.advance(6 * time.Minute)
	e.repairs("the next replacement", 1, reasonTooManyDown)
	if got := lastRequest(e.status()); got != made+1 || len(e.instances()) != 3 {
		t.Fatalf("request %d after %d, %d instances", got, made, len(e.instances()))
	}

	// It joins: the group gets the rest of its scale, and the next node is replaced.
	e.joinNew()
	e.repairs("it joined", 2, reasonTooManyDown)
	if c := conditionOf(e.status(), CondJoinFailing); c["status"] != "False" {
		t.Fatalf("JoinFailing: %+v", c)
	}
}
