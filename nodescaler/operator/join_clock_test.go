// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"testing"
	"time"
)

// staticProvider registers the provider without a heartbeat, so its clock says nothing.
func (e *env) staticProvider() {
	e.registerProvider(time.Time{}, "")
}

// The time that a node has to join is counted by the clock of the operator alone, also with
// another operator: the time of the provider can be hours away.
func TestJoin_OtherClock(t *testing.T) {
	for _, tt := range []struct {
		name string
		skew time.Duration
	}{
		{"the same", 0}, {"12 minutes ahead", 12 * time.Minute}, {"3 hours ahead", 3 * time.Hour},
		{"12 minutes behind", -12 * time.Minute}, {"3 hours behind", -3 * time.Hour},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, "")
			e.skew = tt.skew
			e.now = e.now.Add(600 * time.Millisecond) // the status may not make it earlier
			e.staticProvider()
			e.putGroup(1, nil)
			e.reconcile()
			for minute := 1; minute <= 16; minute++ {
				e.now = e.now.Add(time.Minute)
				e.staticProvider()
				if minute%4 == 0 {
					e.r = e.newReconciler()
				}
				e.reconcile()
				if n, want := e.eventCount("JoinSlow"), min(1, minute/6); n != want { // slow after 5 minutes
					t.Fatalf("minute %d: %d slow, want %d", minute, n, want)
				}
				if n, want := e.eventCount("JoinTimeout"), minute/16; n != want { // late after 15 minutes
					t.Fatalf("minute %d: %d late, want %d", minute, n, want)
				}
			}
		})
	}
}

// Another operator goes on whose clock is hours ahead or behind. The machine that is there
// gets no longer than another whole time, and the next one its own.
func TestJoin_OperatorWithAnotherClock(t *testing.T) {
	for _, skew := range []time.Duration{-3 * time.Hour, 3 * time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			e := newEnv(t, "")
			e.staticProvider()
			e.putGroup(1, nil)
			e.reconcile()
			e.now, e.skew = e.now.Add(10*time.Minute), skew
			e.r = e.newReconciler()
			first := 0
			for minute := 1; minute <= 40; minute++ {
				e.staticProvider()
				e.reconcile()
				if n := e.eventCount("JoinTimeout"); n == 1 && first == 0 {
					first = minute
				} else if n == 2 {
					if first > 17 || minute-first != 16 {
						t.Fatalf("late in minute %d and %d", first, minute)
					}
					return
				}
				e.now = e.now.Add(time.Minute)
			}
			t.Fatal("not late twice")
		})
	}
}

// The provider does not say when it made a machine. Its node has the same time to join.
func TestJoin_ProviderSaysNoTime(t *testing.T) {
	e := newEnv(t, "")
	e.mock.Now = func() time.Time { return time.Time{} }
	e.putGroup(1, nil)
	e.reconcile()
	e.advance(14 * time.Minute)
	e.reconcile()
	if n := e.eventCount("JoinTimeout"); n != 0 {
		t.Fatalf("%d late", n)
	}
	e.advance(2 * time.Minute)
	e.reconcile()
	if n := e.eventCount("JoinTimeout"); n != 1 {
		t.Fatalf("%d late", n)
	}
}

// The age of an orphan is counted by the clock of the operator that sweeps, from when it saw
// the machine first. Another operator counts anew.
func TestOrphans_OtherClock(t *testing.T) {
	for _, skew := range []time.Duration{0, -3 * time.Hour, 3 * time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			e := newEnv(t, "")
			e.skew = skew
			e.staticProvider()
			e.createRaw("r-gone", map[string]string{LabelRegion: "eu", LabelNodeGroup: "deleted-group"})
			pass := func(d time.Duration) {
				e.now = e.now.Add(d)
				e.staticProvider()
			}
			look := func(want int) {
				t.Helper()
				if n := e.sweep(); n != want {
					t.Fatalf("deleted %d, want %d", n, want)
				}
			}
			look(0)
			pass(10 * time.Minute)
			look(0)
			e.r = e.newReconciler()
			look(0)
			pass(10 * time.Minute)
			url := e.url
			e.url = "http://127.0.0.1:1" // a look that cannot read the provider forgets nothing
			e.staticProvider()
			look(0)
			e.url = url
			pass(6 * time.Minute)
			look(1)
		})
	}
}
