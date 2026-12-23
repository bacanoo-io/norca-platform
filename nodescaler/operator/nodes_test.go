// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/bacanoo-io/norca/norca/api"
)

// serveAPI answers the calls of the Norca API by path; another path is a 404.
func serveAPI(t *testing.T, answers map[string]any) *APINodes {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		v, ok := answers[req.URL.Path]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err := json.NewEncoder(w).Encode(v); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(srv.Close)
	client, err := api.NewClient(&api.Config{Address: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &APINodes{Client: client}
}

func TestAPINodes_DetailOfADrainedNode(t *testing.T) {
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	alloc := func(id, desired, client string, modified time.Time, change func(*api.Allocation)) *api.Allocation {
		a := &api.Allocation{ID: id, Name: "web.g[0]", JobID: "web", TaskGroup: "g", Namespace: "default", CreateIndex: 7,
			DesiredStatus: desired, ClientStatus: client, ModifyTime: modified.UnixNano(), Job: &api.Job{Type: new("service")}}
		if desired == "stop" {
			a.DesiredTransition.Migrate = new(true)
		}
		if change != nil {
			change(a)
		}
		return a
	}
	later := start.Add(time.Minute)
	n := serveAPI(t, map[string]any{
		"/v1/node/n1": &api.Node{ID: "n1", Status: "ready", SchedulingEligibility: "ineligible",
			LastDrain: &api.DrainMetadata{StartedAt: start, UpdatedAt: later, Status: api.DrainStatusComplete}},
		"/v1/node/n1/allocations": []*api.Allocation{
			alloc("runs", "run", "running", later, nil),
			alloc("ended", "run", "complete", later, nil),
			alloc("stopped", "stop", "complete", later, nil),
			alloc("before the drain", "stop", "complete", start.Add(-time.Hour), nil),
			alloc("replaced", "stop", "complete", later, func(a *api.Allocation) { a.NextAllocation = "other" }),
			alloc("not by a drain", "stop", "complete", later, func(a *api.Allocation) { a.DesiredTransition.Migrate = nil }),
			alloc("system", "stop", "complete", later, func(a *api.Allocation) { a.Job.Type = new("system") }),
			alloc("agent", "run", "running", later, func(a *api.Allocation) { a.Job.Type = new("system") }),
			alloc("backup", "run", "running", later, func(a *api.Allocation) { a.Job.Type = new("sysbatch") }),
			alloc("backup done", "run", "complete", later, func(a *api.Allocation) { a.Job.Type = new("sysbatch") }),
			alloc("backup stopped", "stop", "complete", later, func(a *api.Allocation) { a.Job.Type = new("sysbatch") }),
		},
	})
	d, err := n.Detail(t.Context(), "n1")
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Allocs) != 1 || d.Allocs[0].ID != "runs" || len(d.Stopped) != 1 || d.Stopped[0].ID != "stopped" ||
		len(d.Sysbatch) != 1 || d.Sysbatch[0].ID != "backup" || d.Stopped[0].Name != "web.g[0]" || d.Stopped[0].CreateIndex != 7 || !d.DrainEnded.Equal(later) {
		t.Fatalf("detail: %+v", d)
	}
}

func TestAPINodes_Unplaced(t *testing.T) {
	job := func(count int, stop bool) *api.Job {
		return &api.Job{Stop: new(stop), TaskGroups: []*api.TaskGroup{{Name: new("g"), Count: new(count)}}}
	}
	alloc := func(name string, index uint64, desired, client string) *api.AllocationListStub {
		return &api.AllocationListStub{Name: name, TaskGroup: "g", CreateIndex: index, DesiredStatus: desired, ClientStatus: client}
	}
	old := alloc("g[0]", 5, "stop", "complete")
	old.ID = "old"
	answers := map[string]any{}
	add := func(id string, j *api.Job, allocs ...*api.AllocationListStub) {
		answers["/v1/job/"+id], answers["/v1/job/"+id+"/allocations"] = j, append(allocs, old)
	}
	add("waits", job(2, false), alloc("g[1]", 6, "run", "running"))
	add("placed", job(2, false), alloc("g[0]", 9, "run", "running"))
	add("done", job(2, false), alloc("g[0]", 9, "run", "complete"))
	add("scaled-down", job(1, false), alloc("g[1]", 6, "run", "running"))
	add("no-group", &api.Job{})
	add("stopped", job(2, true))
	// The drain killed the work of a batch job. The servers place it again, or count it
	// as done: then no evaluation of the group is left.
	batch := func(id string, evals ...*api.Evaluation) {
		j := job(2, false)
		j.Type = new(api.JobTypeBatch)
		add(id, j, alloc("g[1]", 6, "run", "complete"))
		answers["/v1/job/"+id+"/evaluations"] = evals
	}
	failed := func(group string) map[string]*api.AllocationMetric {
		return map[string]*api.AllocationMetric{group: {}}
	}
	ended := &api.Evaluation{Status: api.EvalStatusComplete, FailedTGAllocs: failed("g")}
	batch("batch-blocked", ended, &api.Evaluation{Status: api.EvalStatusBlocked, FailedTGAllocs: failed("g")})
	batch("batch-pending", &api.Evaluation{Status: api.EvalStatusPending})
	batch("batch-done", ended)
	batch("batch-other-group", &api.Evaluation{Status: api.EvalStatusBlocked, FailedTGAllocs: failed("h")})
	// The group ran less than its count before the drain. The place that got free may go
	// to another name: then no work was lost.
	drained := time.Unix(1000, 0)
	at := func(a *api.AllocationListStub, version uint64, made, changed int) *api.AllocationListStub {
		a.JobVersion, a.CreateTime, a.ModifyTime = version, drained.Add(time.Duration(made)*time.Second).UnixNano(),
			drained.Add(time.Duration(changed)*time.Second).UnixNano()
		return a
	}
	short := func(id string, others ...*api.AllocationListStub) {
		add(id, job(3, false), append(others, alloc("g[1]", 6, "run", "running"))...)
	}
	short("another-name", at(alloc("g[2]", 9, "run", "running"), 0, 1, 1))
	notNeeded := at(alloc("g[2]", 3, "stop", "complete"), 0, -9, -5)
	notNeeded.DesiredDescription = descNotNeeded
	short("another-name-after-an-old-one", at(alloc("g[2]", 9, "run", "running"), 0, 1, 1), notNeeded)
	short("made-before", at(alloc("g[2]", 9, "run", "running"), 0, -1, 1))
	short("in-place-of-a-failed-one", at(alloc("g[2]", 9, "run", "running"), 0, 1, 1), at(alloc("g[2]", 6, "run", "failed"), 0, -9, 1))
	short("in-place-of-another-drained-one", at(alloc("g[2]", 9, "run", "running"), 0, 1, 1), at(alloc("g[3]", 6, "stop", "complete"), 0, -9, 1))
	short("another-version", at(alloc("g[2]", 9, "run", "running"), 1, 1, 1))
	n := serveAPI(t, answers)

	var stopped []NodeAlloc
	for _, id := range []string{"waits", "batch-blocked", "batch-pending", "made-before", "in-place-of-a-failed-one",
		"in-place-of-another-drained-one", "another-version", "batch-done", "batch-other-group",
		"placed", "done", "scaled-down", "no-group", "stopped", "gone", "another-name", "another-name-after-an-old-one"} {
		stopped = append(stopped, NodeAlloc{ID: "old", Namespace: "default", JobID: id, Group: "g", Name: "g[0]", CreateIndex: 5, Drained: drained})
	}
	got, err := n.Unplaced(t.Context(), stopped)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, stopped[:7]) {
		t.Fatalf("unplaced: %+v", got)
	}
}

// TestAPINodes_Unplaced_EachName goes through all groups of one to three names, each with
// one of the histories below. The work that the drain stopped lost its place when it has
// no successor, unless a name that nobody waited for at the drain got one.
func TestAPINodes_Unplaced_EachName(t *testing.T) {
	const version, earlier, unneeded = 4, 2, 1
	began := time.Unix(1000, 0)
	type made struct {
		desired, client string
		version         uint64 // unneeded: stopped as its job did not need it any more
		at, changed     int    // seconds from the start of the drain
	}
	ran := made{"run", "running", version, -900, -800}
	next := made{"run", "running", version, 20, 21}
	histories := []struct {
		name   string
		allocs []made
		// isOurs: the drain stopped the first one. lost, waits, extra: it has no successor,
		// other work that ended since the drain has none, or the name is a new one.
		isOurs, lost, waits, extra bool
	}{
		{name: "runs", allocs: []made{ran}},
		{name: "drained", allocs: []made{{"stop", "complete", version, -900, 5}}, isOurs: true, lost: true},
		{name: "drained, replaced", allocs: []made{{"stop", "complete", version, -900, 5}, next}, isOurs: true},
		{name: "waited for a place and waits"},
		{name: "waited for a place and got it", allocs: []made{next}, extra: true},
		{name: "of a higher count before, got a place", allocs: []made{{"stop", "complete", unneeded, -900, -100}, next}, extra: true},
		{name: "failed before", allocs: []made{{"run", "failed", version, -900, -10}}},
		{name: "failed before, replaced", allocs: []made{{"run", "failed", version, -900, -10}, next}},
		{name: "failed long before in an earlier version, replaced", allocs: []made{{"run", "failed", earlier, -900, -700}, next}},
		{name: "failed twice before, replaced", allocs: []made{{"stop", "failed", version, -900, -700}, {"run", "failed", version, -600, -10}, next}},
		{name: "lost before", allocs: []made{{"stop", "lost", version, -900, -10}}},
		{name: "lost before, replaced", allocs: []made{{"stop", "lost", version, -900, -10}, next}},
		{name: "failed since, replaced", allocs: []made{{"run", "failed", version, -900, 10}, next}},
		{name: "preempted before, replaced", allocs: []made{{"evict", "complete", version, -900, -10}, next}},
		{name: "of a node drained before, replaced", allocs: []made{{"stop", "complete", version, -900, -10}, next}},
		{name: "of a node drained before a new version, replaced", allocs: []made{{"stop", "complete", earlier, -900, -10}, next}},
		{name: "needed no more after it failed, replaced", allocs: []made{{"run", "failed", earlier, -900, -700}, {"stop", "complete", unneeded, -600, -10}, next}},
		{name: "of a node drained since", allocs: []made{{"stop", "complete", version, -900, 10}}, waits: true},
		{name: "of a node drained since, replaced", allocs: []made{{"stop", "complete", version, -900, 10}, next}},
	}

	answers := map[string]any{}
	n := serveAPI(t, answers)
	cases, wrong := 0, 0
	var each func(count int, picked []int)
	each = func(count int, picked []int) {
		if len(picked) < count {
			for i := range histories {
				each(count, append(slices.Clone(picked), i))
			}
			return
		}
		var allocs []*api.AllocationListStub
		var stopped []NodeAlloc
		var names []string
		lost, waits, extra := 0, 0, 0
		for i, p := range picked {
			h := histories[p]
			names = append(names, h.name)
			for j, m := range h.allocs {
				a := &api.AllocationListStub{ID: fmt.Sprintf("a%d-%d", i, j), Name: fmt.Sprintf("g[%d]", i), TaskGroup: "g",
					JobVersion: m.version, DesiredStatus: m.desired, ClientStatus: m.client, CreateIndex: uint64(1000 + m.at),
					CreateTime: began.Add(time.Duration(m.at) * time.Second).UnixNano(),
					ModifyTime: began.Add(time.Duration(m.changed) * time.Second).UnixNano()}
				if m.version == unneeded {
					a.DesiredDescription = descNotNeeded
				}
				allocs = append(allocs, a)
				if h.isOurs && j == 0 {
					stopped = append(stopped, NodeAlloc{ID: a.ID, Namespace: "default", JobID: "j", Group: "g", Name: a.Name,
						CreateIndex: a.CreateIndex, Drained: began})
				}
			}
			for _, c := range []struct {
				is bool
				n  *int
			}{{h.lost, &lost}, {h.waits, &waits}, {h.extra, &extra}} {
				if c.is {
					*c.n++
				}
			}
		}
		if len(stopped) == 0 {
			return
		}
		cases++
		answers["/v1/job/j"] = &api.Job{Stop: new(false), TaskGroups: []*api.TaskGroup{{Name: new("g"), Count: new(count)}}}
		answers["/v1/job/j/allocations"] = allocs
		got, err := n.Unplaced(t.Context(), stopped)
		if err != nil {
			t.Fatal(err)
		}
		if want := max(lost-max(extra-waits, 0), 0); len(got) != want {
			if wrong++; wrong <= 20 {
				t.Errorf("%q: %d without a place, want %d", names, len(got), want)
			}
		}
	}
	for count := 1; count <= 3; count++ {
		each(count, nil)
	}
	t.Logf("%d of %d wrong", wrong, cases)
}
