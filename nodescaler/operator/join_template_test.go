// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"fmt"
	"testing"
	"time"

	provider "github.com/bacanoo-io/norca-platform/provider/node"
)

// newStart returns the fields of a group that starts its row of failures anew: with a new
// template, or by hand.
func newStart(isByHand bool) map[string]any {
	if isByHand {
		return map[string]any{"join": map[string]any{"resume_generation": 1}}
	}
	return map[string]any{"node": map[string]any{"parameters": map[string]any{"image": "norca-worker-4"}}}
}

// The machines that were asked for before the template changed say nothing about the new one,
// however they fail. Those of the new one count, and stop the group.
func TestJoin_OldMachinesDoNotCount(t *testing.T) {
	for name, tt := range map[string]struct{ isByHand, isRefused bool }{
		"a new template, late":          {},
		"a new template, failed":        {isRefused: true},
		"started again by hand, late":   {isByHand: true},
		"started again by hand, failed": {isByHand: true, isRefused: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, "")
			e.putGroup(3, nil)
			e.reconcile()
			e.advance(10 * time.Minute)
			e.putGroup(3, newStart(tt.isByHand))
			e.reconcile()
			e.failJoins(tt.isRefused)
			e.r = e.newReconciler() // the number is in the status
			e.reconcile()
			st := e.status()
			if n := len(e.instances()); n != 3 || joinFailures(st) != 0 || conditionOf(st, CondJoinFailing)["status"] != "False" {
				t.Fatalf("%d instances, join %+v", n, st["join"])
			}
			for _, inst := range e.instances() {
				if inst.RequestID != "eu/workers-dc1/2" {
					t.Fatalf("instance %+v", inst)
				}
			}
			e.failJoins(tt.isRefused)
			e.stopped("the new ones failed", 0, reasonTooManyFailures)
		})
	}
}

// Nor does a machine from before end the row of the failures of the new template.
func TestJoin_OldMachineJoins(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(1, nil)
	e.reconcile()
	old := e.instances()[0]
	e.putGroup(3, newStart(false))
	e.reconcile()
	for _, inst := range e.instances() {
		if inst.ID != old.ID {
			e.mock.Fail("dc1", inst.ID, "Quota", "no room")
		}
	}
	e.reconcile()
	if st := e.status(); joinFailures(st) != 2 {
		t.Fatalf("join: %+v", st["join"])
	}
	e.nodes.set(Node{ID: "n1", Instance: old.Name, Ready: true})
	e.reconcile()
	if st := e.status(); joinFailures(st) != 2 || e.eventCount("NodeJoined") != 1 {
		t.Fatalf("join: %+v, %d joined", st["join"], e.eventCount("NodeJoined"))
	}
}

// The look that made the machines of the new template did not write its status. They count.
func TestJoin_NewTemplateIsNotWritten(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(1, nil)
	e.reconcile()
	before := e.status()
	e.putGroup(4, newStart(false))
	e.reconcile()
	e.setStatus(before)
	e.reconcile()
	e.advance(16 * time.Minute)
	e.reconcile()
	if st := e.status(); joinFailures(st) != 3 {
		t.Fatalf("join: %+v", st["join"])
	}
}

// A request from before the change whose machines the provider does not list is made again with
// its own number. A provider that has none of them left makes machines of the new template, whose
// failures count. One that has them answers with those of the old one, which do not.
func TestJoin_RequestIsMadeAgain(t *testing.T) {
	for _, isLost := range []bool{true, false} {
		t.Run(fmt.Sprintf("the machines are lost %t", isLost), func(t *testing.T) {
			e := newEnv(t, "")
			if !isLost {
				e.lag.hide(func(provider.Instance) bool { return true })
			}
			e.putGroup(3, nil)
			e.reconcile()
			if isLost {
				for _, inst := range e.instances() {
					if err := e.mock.Delete(t.Context(), "dc1", inst.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
			e.putGroup(3, newStart(false))
			e.reconcile()
			e.advance(e.r.cfg.ListGrace + time.Second)
			e.reconcile()
			for _, inst := range e.instances() {
				if inst.RequestID != "eu/workers-dc1/1" {
					t.Fatalf("instance %+v", inst)
				}
			}
			e.lag.hide(nil)
			e.r = e.newReconciler()
			e.reconcile()
			e.failJoins(true)
			e.reconcile()
			want := 0.0
			if isLost {
				want = 3
			}
			if st := e.status(); joinFailures(st) != want || e.eventCount("InstanceFailed") != 3 {
				t.Fatalf("join: %+v, %d failed", st["join"], e.eventCount("InstanceFailed"))
			}
		})
	}
}
