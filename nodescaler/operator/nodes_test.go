// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"encoding/json"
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
		},
	})
	d, err := n.Detail(t.Context(), "n1")
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Allocs) != 1 || d.Allocs[0].ID != "runs" || len(d.Stopped) != 1 || d.Stopped[0].ID != "stopped" ||
		d.Stopped[0].Name != "web.g[0]" || d.Stopped[0].CreateIndex != 7 || !d.DrainEnded.Equal(later) {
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
	short("another-name-after-an-old-one", at(alloc("g[2]", 9, "run", "running"), 0, 1, 1), at(alloc("g[2]", 3, "stop", "complete"), 0, -9, -5))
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
