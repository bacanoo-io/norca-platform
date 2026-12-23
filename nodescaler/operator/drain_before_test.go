// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bacanoo-io/norca/norca/api"
)

// nothing is a time before all others: the servers have forgotten nothing.
const nothing = -10000

// step is an allocation of a name: made and ended at a time in seconds from the start of
// the drain, 0 for one that has not ended, as desired, client and desc say.
type step struct {
	made, ended           int
	desired, client, desc string
}

// history is what became of a name of a group.
type history struct {
	name  string
	steps []step
	// isOurs: the drain stops the work. isFree: nobody waited for a place at the drain.
	isOurs, isFree bool
}

const (
	descMigrate = "alloc is being migrated"
	descUpdate  = "alloc is being updated due to job update"
	descLost    = "alloc is lost since its node is down"
)

var (
	next      = step{made: 20}
	drained   = step{-900, 5, "stop", "complete", descMigrate}
	unneeded  = step{-900, -100, "stop", "complete", descNotNeeded}
	failed    = step{-900, -10, "run", "failed", ""}
	histories = []history{
		{name: "runs", steps: []step{{made: -900}}},
		{name: "drained", steps: []step{drained}, isOurs: true},
		{name: "drained, replaced", steps: []step{drained, next}, isOurs: true},
		{name: "never placed", isFree: true},
		{name: "never placed before, placed", steps: []step{next}, isFree: true},
		{name: "not needed before", steps: []step{unneeded}, isFree: true},
		{name: "not needed before, placed", steps: []step{unneeded, next}, isFree: true},
		{name: "updated, then not needed, placed", steps: []step{{-950, -920, "stop", "complete", descUpdate}, unneeded, next}, isFree: true},
		{name: "failed, then not needed, placed", steps: []step{{-950, -920, "run", "failed", ""}, unneeded, next}, isFree: true},
		{name: "failed before", steps: []step{failed}},
		{name: "failed before, replaced", steps: []step{failed, next}},
		{name: "not needed, needed again, failed, replaced", steps: []step{{-990, -950, "stop", "complete", descNotNeeded}, failed, next}},
		{name: "lost before, replaced", steps: []step{{-900, -600, "stop", "lost", descLost}, next}},
		{name: "preempted before, replaced", steps: []step{{-900, -10, "evict", "complete", ""}, next}},
		{name: "drained elsewhere before", steps: []step{{-900, -10, "stop", "complete", descMigrate}}},
		{name: "drained elsewhere before, replaced", steps: []step{{-900, -10, "stop", "complete", descMigrate}, next}},
		{name: "failed since", steps: []step{{-900, 10, "run", "failed", ""}}},
		{name: "failed since, replaced", steps: []step{{-900, 10, "run", "failed", ""}, next}},
		{name: "drained elsewhere since", steps: []step{{-900, 10, "stop", "complete", descMigrate}}},
		{name: "drained elsewhere since, replaced", steps: []step{{-900, 10, "stop", "complete", descMigrate}, next}},
	}
)

// at returns the allocations of a name as the servers list them at a time. Those that
// ended before forgotten are gone.
func (h history) at(name, now, forgotten int) []*api.AllocationListStub {
	var out []*api.AllocationListStub
	for i, s := range h.steps {
		a := &api.AllocationListStub{ID: fmt.Sprintf("a%d-%d", name, i), Name: fmt.Sprintf("g[%d]", name), TaskGroup: "g",
			CreateIndex: uint64(1000 + s.made), DesiredStatus: "run", ClientStatus: "running"}
		switch hasEnded := s.desired != "" && s.ended <= now; {
		case s.made > now || hasEnded && s.ended < forgotten:
			continue
		case hasEnded:
			a.DesiredStatus, a.ClientStatus, a.DesiredDescription = s.desired, s.client, s.desc
		}
		out = append(out, a)
	}
	return out
}

func (h history) runsAt(now int) bool {
	return slices.ContainsFunc(h.at(0, now, nothing), func(a *api.AllocationListStub) bool { return isWorking(a.DesiredStatus, a.ClientStatus) })
}

// after is what else happens to the group between the drain and the look at it.
type after struct {
	name      string
	forgotten int  // the servers forget what ended before
	count     int  // is added to the count
	isFull    bool // the names of a higher count find no place
	isUpdated bool
}

// TestLostWork_EachName goes through all groups of one to three names, each with one of
// the histories, and what may happen to the group after the drain. The expected number
// comes from the counts alone: how many of the names that ran or were free ran before the
// drain, and how many of them run now.
func TestLostWork_EachName(t *testing.T) {
	const later = 5000
	afters := []after{
		{name: "nothing", forgotten: nothing},
		{name: "ended before is forgotten", forgotten: 1},
		{name: "all that ended is forgotten", forgotten: later},
		{name: "count raised", count: 1, forgotten: nothing},
		{name: "count raised, no place", count: 1, isFull: true, forgotten: nothing},
		{name: "count raised, forgotten", count: 1, forgotten: later},
		{name: "count lowered", count: -1, forgotten: nothing},
		{name: "count lowered, forgotten", count: -1, forgotten: later},
		{name: "registered again", isUpdated: true, forgotten: nothing},
		{name: "registered again, forgotten", isUpdated: true, forgotten: later},
		{name: "registered again, raised", isUpdated: true, count: 1, forgotten: nothing},
	}
	cases, wrong := map[string]int{}, map[string]int{}
	check := func(picked []history, by after) {
		count := len(picked)
		before := GroupBefore{Group: "g", Count: count}
		var atDrain, now []*api.AllocationListStub
		var stopped []NodeAlloc
		names, ranBefore, runsNow, working := []string{}, 0, 0, 0
		for i, h := range picked {
			names = append(names, h.name)
			atDrain = append(atDrain, h.at(i, 0, nothing)...)
			list := h.at(i, later, by.forgotten)
			isDropped := i >= count+by.count
			for _, a := range slices.Clone(list) {
				if !isWorking(a.DesiredStatus, a.ClientStatus) {
					continue
				}
				switch {
				case isDropped:
					a.DesiredStatus, a.ClientStatus, a.DesiredDescription = "stop", "complete", descNotNeeded
				case by.isUpdated: // the next version is another allocation of the name
					list = append(list, &api.AllocationListStub{ID: a.ID + "-new", Name: a.Name, TaskGroup: "g", JobVersion: 1,
						CreateIndex: 4000, DesiredStatus: "run", ClientStatus: "running"})
					a.DesiredStatus, a.ClientStatus, a.DesiredDescription = "stop", "complete", descUpdate
				}
			}
			now = append(now, list...)
			if h.isOurs {
				a := h.at(i, 0, nothing)[0]
				stopped = append(stopped, NodeAlloc{ID: a.ID, Group: "g", Name: a.Name, CreateIndex: a.CreateIndex})
			}
			ran, runs := h.runsAt(0), h.runsAt(later) && !isDropped
			if ran {
				ranBefore++
			}
			if runs {
				working++
				if ran || h.isFree {
					runsNow++
				}
			}
		}
		if len(stopped) == 0 {
			return
		}
		for i := count; i < count+by.count && !by.isFull; i++ { // the new names got their place
			now = append(now, history{steps: []step{next}}.at(i, later, nothing)...)
			working++
		}
		without := 0 // drained work without a successor
		for i, h := range picked {
			if h.isOurs && (!h.runsAt(later)) && i < count {
				without++
			}
		}
		want := max(min(ranBefore-runsNow, without, count+by.count-working), 0)
		before.read(atDrain)
		got := lostWork(stopped, &before, count+by.count, false, now)
		if cases[by.name]++; len(got) != want {
			if wrong[by.name]++; wrong[by.name] <= 5 {
				t.Errorf("%s, %q: %d without a place, want %d (free %v, waited %v)", by.name, names, len(got), want, before.Free, before.Waited)
			}
		}
	}
	for _, by := range afters {
		for _, a := range histories {
			check([]history{a}, by)
			for _, b := range histories {
				check([]history{a, b}, by)
				for _, c := range histories {
					check([]history{a, b, c}, by)
				}
			}
		}
		t.Logf("%s: %d of %d wrong", by.name, wrong[by.name], cases[by.name])
	}
}

// What is not kept holds the node, it does not let it go. g[0] is drained and waits; many
// other names were free or waited, and all run now.
func TestGroupBefore_Bounds(t *testing.T) {
	const others = 2 * maxNames
	for _, tc := range []struct {
		name         string
		before       history
		runs         int // of the others
		free, waited int // that are kept
		want         int // allocations without a place
	}{
		{"free, all run", history{steps: []step{{made: 20}}}, others, maxNames, 0, 0},
		{"free, one that is kept runs", history{steps: []step{{made: 20}}}, 1, maxNames, 0, 1},
		{"waited, all run", history{steps: []step{failed, next}}, others, 0, maxNames, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := GroupBefore{Group: "g", Count: 1 + others}
			d := history{steps: []step{drained}}
			atDrain, now := d.at(0, 0, nothing), d.at(0, 5000, nothing)
			for i := 1; i <= others; i++ {
				atDrain = append(atDrain, tc.before.at(i, 0, nothing)...)
				if i <= tc.runs {
					now = append(now, tc.before.at(i, 5000, nothing)...)
				}
			}
			b.read(atDrain)
			if len(b.Free) != tc.free || len(b.Waited) != tc.waited {
				t.Fatalf("free %v, waited %v", b.Free, b.Waited)
			}
			// The count is one above, so that it does not decide.
			stopped := []NodeAlloc{{Group: "g", Name: "g[0]", CreateIndex: 100}}
			if got := lostWork(stopped, &b, 2+others, false, now); len(got) != tc.want {
				t.Fatalf("%d without a place, want %d", len(got), tc.want)
			}
		})
	}
}

// What is kept goes through the status to the question after the drain: the job had a free
// name, so the drained work without a place does not hold the node.
func TestDrain_KeepsWhatWasBefore(t *testing.T) {
	before := []GroupBefore{{Namespace: "default", JobID: "web", Group: "g", Count: 2, Free: []int{1}}}
	work := allocs("web", 1)
	for _, isKept := range []bool{true, false} {
		keep := func(e *env) {
			if isKept {
				e.nodes.before = before
			}
		}
		t.Run(fmt.Sprintf("scale down, kept %t", isKept), func(t *testing.T) {
			e, _ := grown(t, 2, nil)
			keep(e)
			e.putGroup(1, nil)
			e.reconcile()
			e.stopWork(e.nodes.drains[0], work)
			e.reconcile()
			if n := len(e.instances()); (n == 1) != isKept {
				t.Fatalf("%d instances, status %v", n, e.status())
			}
		})
		t.Run(fmt.Sprintf("replacement, kept %t", isKept), func(t *testing.T) {
			e := rollEnv(t, 3, nil)
			keep(e)
			old := e.firstNode()
			e.setMeta(old, map[string]string{MetaReplace: "true"})
			e.reconcile()
			e.joinAll(nil)
			e.reconcile()
			e.advance(time.Minute)
			e.stopWork(old, work)
			e.reconcile()
			if e.hasNode(old) == isKept {
				t.Fatalf("node there %t, status %v", !isKept, e.status()["rollout"])
			}
		})
		t.Run(fmt.Sprintf("deletion, kept %t", isKept), func(t *testing.T) {
			e, _ := deletionEnv(t, nil)
			keep(e)
			e.reconcile()
			e.stopWork("n1", work)
			e.reconcile()
			if n := len(e.instances()); (n == 0) != isKept {
				t.Fatalf("%d instances, status %v", n, e.status()["deletion"])
			}
		})
	}
}

// A deletion that waits for a full quota says so, and what to do.
func TestDeletion_FullQuota(t *testing.T) {
	e, _ := deletionEnv(t, nil)
	e.now = time.Unix(0, e.backend.GetObject(NodeGroupKind, "", "workers-dc1").DeletionTime)
	e.advance(0)
	e.reconcile()
	work := allocs("web", 1)
	work[0].Quota = "small"
	e.stopWork("n1", work)
	for range 3 {
		e.reconcile()
		e.advance(time.Hour)
	}
	c := conditionOf(e.status(), CondDeletionBlocked)
	msg, _ := c["message"].(string)
	for _, part := range []string{"web-a", "the quota small is full: raise it", "deletion.policy to terminate"} {
		if c["status"] != "True" || !strings.Contains(msg, part) {
			t.Fatalf("no %q in DeletionBlocked %v", part, c)
		}
	}
}

func TestAPINodes_Before(t *testing.T) {
	job := &api.Job{TaskGroups: []*api.TaskGroup{{Name: new("g"), Count: new(3)}, {Name: new("full"), Count: new(1)}}}
	n := serveAPI(t, map[string]any{"/v1/job/j": job, "/v1/job/j/allocations": []*api.AllocationListStub{
		{Name: "j.g[1]", TaskGroup: "g", CreateIndex: 5, DesiredStatus: "run", ClientStatus: "running"},
		{Name: "j.g[2]", TaskGroup: "g", CreateIndex: 6, DesiredStatus: "stop", ClientStatus: "lost"},
		{Name: "j.full[0]", TaskGroup: "full", CreateIndex: 7, DesiredStatus: "run", ClientStatus: "running"},
	}})
	work := []NodeAlloc{{Namespace: "default", JobID: "gone", Group: "g"}, {Namespace: "default", JobID: "j", Group: "full"},
		{Namespace: "default", JobID: "j", Group: "g"}, {Namespace: "default", JobID: "j", Group: "g"}}
	got, err := n.Before(t.Context(), work)
	want := []GroupBefore{{Namespace: "default", JobID: "j", Group: "g", Count: 3, Free: []int{0}, Waited: []int{2}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v, %v", got, err)
	}
	if again := readBefore(normalize(map[string]any{"x": beforeDocs(got)})["x"]); !reflect.DeepEqual(again, want) {
		t.Fatalf("read again %+v", again)
	}
}
