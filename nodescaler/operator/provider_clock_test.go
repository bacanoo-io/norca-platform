// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"strings"
	"testing"
	"time"
)

// beat lets the time pass; the provider writes its heartbeat each half minute by its own clock,
// which is off by skew.
func (e *env) beat(d, skew time.Duration) {
	for end := e.now.Add(d); e.now.Before(end); {
		e.now = e.now.Add(30 * time.Second)
		e.registerProvider(e.now.Add(skew), "")
		e.reconcile()
	}
}

func (e *env) available() bool {
	return conditionOf(e.status(), CondProviderAvailable)["status"] == "True"
}

// A provider is alive when its heartbeat changes, whatever the difference of the clocks is, and
// gone when it did not change for the TTL by the clock of the operator.
func TestProviderHeartbeat_AnotherClock(t *testing.T) {
	for name, skew := range map[string]time.Duration{
		"same": 0, "behind": -time.Hour, "a little behind": -4 * time.Minute, "ahead": time.Hour,
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, "")
			e.registerProvider(e.now.Add(skew), "")
			e.putGroup(2, nil)
			e.reconcile()
			e.beat(time.Minute, skew)
			if !e.available() || len(e.instances()) != 2 {
				t.Fatalf("a provider that is alive: %v, %d instances", conditionOf(e.status(), CondProviderAvailable), len(e.instances()))
			}

			// It dies.
			e.now = e.now.Add(e.r.cfg.ProviderTTL)
			e.reconcile()
			if !e.available() {
				t.Fatal("gone before the TTL")
			}
			e.now = e.now.Add(time.Second)
			e.reconcile()
			c := conditionOf(e.status(), CondProviderAvailable)
			if c["status"] != "False" || c["reason"] != "ProviderUnavailable" || !strings.Contains(c["message"].(string), "3m1s") {
				t.Fatalf("a provider that is gone: %v", c)
			}

			// And comes back.
			e.beat(30*time.Second, skew)
			if !e.available() {
				t.Fatalf("a provider that is back: %v", conditionOf(e.status(), CondProviderAvailable))
			}
		})
	}
}

// An operator that starts anew has seen no change yet. It takes a provider for gone whose heartbeat
// is old, until it changes, and one with a heartbeat that is to come for the TTL and no longer.
func TestProviderHeartbeat_NewOperator(t *testing.T) {
	t.Run("died before", func(t *testing.T) {
		e := newEnv(t, "")
		e.putGroup(1, nil)
		e.registerProvider(e.now.Add(-time.Hour), "")
		for range 10 {
			e.reconcile()
			if e.available() || len(e.instances()) != 0 {
				t.Fatal("a provider that died before the operator started is available")
			}
			e.now = e.now.Add(time.Minute)
		}
	})
	t.Run("died before with a clock ahead", func(t *testing.T) {
		e := newEnv(t, "")
		e.putGroup(1, nil)
		e.registerProvider(e.now.Add(time.Hour), "")
		e.reconcile()
		e.now = e.now.Add(e.r.cfg.ProviderTTL + time.Second)
		e.reconcile()
		if e.available() {
			t.Fatal("a provider that died is available for longer than the TTL")
		}
	})
	t.Run("alive", func(t *testing.T) {
		e := newEnv(t, "")
		e.putGroup(1, nil)
		e.beat(time.Minute, -time.Hour)
		e.r = e.newReconciler()
		e.reconcile() // it has to see a change first
		e.beat(30*time.Second, -time.Hour)
		if !e.available() {
			t.Fatalf("after the first change: %v", conditionOf(e.status(), CondProviderAvailable))
		}
	})
	t.Run("alive, same clock", func(t *testing.T) {
		e := newEnv(t, "")
		e.putGroup(1, nil)
		e.beat(time.Minute, 0)
		e.r = e.newReconciler()
		e.reconcile()
		if !e.available() {
			t.Fatal("a provider with a fresh heartbeat has to wait")
		}
	})
}
