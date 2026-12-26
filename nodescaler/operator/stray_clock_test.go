// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"testing"
	"time"
)

// A node that was foreign only because its instance was not known yet is made eligible again,
// whatever the clock of the provider says: it carries the request of the instance. One that took
// the name of an instance to come does not, and stays ineligible.
func TestStray_ClockOfTheProvider(t *testing.T) {
	const name = "eu-workers-dc1-1-1"
	for skewName, skew := range map[string]time.Duration{"same": 0, "ahead": time.Hour, "behind": -time.Hour} {
		t.Run("its own instance, "+skewName, func(t *testing.T) {
			e := lostStatusWriteSkew(t, nodeOfInstance("n1", name, 10), skew)
			e.setMeta("n1", map[string]string{MetaRequest: "eu/workers-dc1/1"})
			e.reconcile()
			if e.nodes.eligible("n1") {
				t.Fatal("the node is not foreign")
			}
			e.lag.hide(nil)
			e.reconcile()
			if !e.nodes.eligible("n1") || e.status()["madeIneligible"] != nil {
				t.Fatalf("the node of a listed instance stays ineligible: %v", e.status()["madeIneligible"])
			}
		})
		t.Run("the name taken in advance, "+skewName, func(t *testing.T) {
			e := newEnv(t, "")
			e.mock.Now = func() time.Time { return e.now.Add(skew) }
			e.putGroup(1, nil)
			e.reconcile()
			const next = "eu-workers-dc1-2-1"
			// It was started from the bootstrap of the first request, with another name.
			e.nodes.set(nodeOfInstance("n1", name, 10), nodeOfInstance("ghost", next, 20))
			e.setMeta("ghost", map[string]string{MetaRequest: "eu/workers-dc1/1"})
			e.reconcile()
			e.advance(time.Minute)
			e.putGroup(2, nil)
			e.reconcile()
			e.reconcile()
			if !slicesContainsName(e.instances(), next) {
				t.Fatalf("instances: %+v", e.instances())
			}
			if e.nodes.eligible("ghost") || e.eventCount("NodeEligible") != 0 {
				t.Fatal("a node that took the name in advance was made eligible")
			}
		})
	}
}

// The provider lists its instances without their requests. Then the times say whether a node is
// that of the instance, though the node names a request.
func TestStray_ProviderNamesNoRequest(t *testing.T) {
	const first, next = "eu-workers-dc1-1-1", "eu-workers-dc1-2-1"
	t.Run("its own instance", func(t *testing.T) {
		e := lostStatusWrite(t, nodeOfInstance("n1", first, 10))
		e.lag.unnamed = true
		e.setMeta("n1", map[string]string{MetaRequest: "eu/workers-dc1/1"})
		e.reconcile()
		if e.nodes.eligible("n1") {
			t.Fatal("the node is not foreign")
		}
		e.lag.hide(nil)
		e.reconcile()
		if !e.nodes.eligible("n1") {
			t.Fatal("the node of a listed instance stays ineligible")
		}
	})
	t.Run("the name taken in advance", func(t *testing.T) {
		e := newEnv(t, "")
		e.putGroup(1, nil)
		e.reconcile()
		e.nodes.set(nodeOfInstance("n1", first, 10), nodeOfInstance("ghost", next, 20))
		e.setMeta("ghost", map[string]string{MetaRequest: "eu/workers-dc1/2"})
		e.reconcile()
		e.advance(time.Minute)
		e.putGroup(2, nil)
		e.reconcile()
		e.lag.unnamed = true // from the first listing with the instance on
		e.reconcile()
		if !slicesContainsName(e.instances(), next) {
			t.Fatalf("instances: %+v", e.instances())
		}
		if e.nodes.eligible("ghost") || e.eventCount("NodeEligible") != 0 {
			t.Fatal("a node that took the name in advance was made eligible")
		}
	})
}
