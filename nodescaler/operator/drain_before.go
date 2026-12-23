// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/bacanoo-io/norca/norca/api"
)

// What the operator keeps of the work on a node before its drain. A task group can run
// less than its count: its quota is full, say, and some of its names have no allocation.
// The place that the drain frees may then go to such a name, and the drained work waits.
// The group runs as much as before, so the drain lost nothing and the node may go.
//
// Later nobody can tell which names were free at the drain: the servers forget what
// ended, the count changes and the job gets new versions. So the operator writes the free
// names into the status of the group before it starts the drain, and compares only what
// runs. Groups that ran their count have no free name and are not kept, which is nearly
// all. What is not kept holds the node: the work of a name then needs a successor.
//
// The drain starts only when that is stored. When the next status write is lost, the
// operator finds the drain that it started by the mark written with the names (drainMark),
// and does not start it again: the servers would count the stopped work from the new start.

const (
	// maxBefore is how many groups are kept for a node, maxNames how many names for each
	// of the two lists of a group, and maxNodesBefore for how many nodes a deletion keeps
	// any.
	maxBefore      = 10
	maxNames       = 16
	maxNodesBefore = 50

	// descNotNeeded is what the servers say of an allocation that they stopped because
	// the count of its group went down, or its job was stopped.
	descNotNeeded = "alloc not needed due to job update"
)

// GroupBefore is a task group with free names, as it was before a drain. The names are
// numbers from 0 to Count-1.
type GroupBefore struct {
	Namespace, JobID, Group string

	Count int
	// Free are the names without work that nobody waited for.
	Free []int
	// Waited are the names whose work had failed, was lost, or was stopped on another
	// node, and had no new place yet. The other names ran.
	Waited []int
}

// Before implements NodeLister.
func (n *APINodes) Before(ctx context.Context, work []NodeAlloc) ([]GroupBefore, error) {
	var out []GroupBefore
	type group struct{ namespace, job, name string }
	seen := map[group]bool{}
	for _, a := range work {
		g := group{a.Namespace, a.JobID, a.Group}
		if seen[g] || len(out) == maxBefore {
			continue
		}
		seen[g] = true
		q := (&api.QueryOptions{Namespace: a.Namespace}).WithContext(ctx)
		job, _, err := n.Client.Jobs().Info(a.JobID, q)
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		allocs, _, err := n.Client.Jobs().Allocations(a.JobID, false, q)
		if err != nil {
			return nil, err
		}
		b := GroupBefore{Namespace: a.Namespace, JobID: a.JobID, Group: a.Group, Count: countOf(job, a.Group)}
		b.read(allocs)
		if len(b.Free) > 0 {
			out = append(out, b)
		}
	}
	return out, nil
}

// read finds the names without work. The last allocation of a name tells whether its work
// was to come back.
func (b *GroupBefore) read(allocs []*api.AllocationListStub) {
	last, runs := map[int]*api.AllocationListStub{}, map[int]bool{}
	for _, a := range allocs {
		if a.TaskGroup != b.Group {
			continue
		}
		i := nameIndex(a.Name)
		runs[i] = runs[i] || isWorking(a.DesiredStatus, a.ClientStatus)
		if last[i] == nil || last[i].CreateIndex < a.CreateIndex {
			last[i] = a
		}
	}
	for i := range b.Count {
		switch a := last[i]; {
		case runs[i]:
		case a == nil || a.DesiredDescription == descNotNeeded:
			if len(b.Free) < maxNames {
				b.Free = append(b.Free, i)
			}
		case len(b.Waited) < maxNames: // one that is left out counts as work that ran
			b.Waited = append(b.Waited, i)
		}
	}
}

// spare returns how many places the free names got since the drain. The work that ran
// under the other names and does not any more, apart from the drained work without a
// successor (left), comes first.
func (b *GroupBefore) spare(left []NodeAlloc, runs map[int]bool) int {
	if b == nil {
		return 0
	}
	n := 0
	for i := range b.Count {
		switch isFree := slices.Contains(b.Free, i); {
		case isFree && runs[i]:
			n++
		case isFree || runs[i] || slices.Contains(b.Waited, i):
		case !slices.ContainsFunc(left, func(a NodeAlloc) bool { return nameIndex(a.Name) == i }):
			n--
		}
	}
	return max(n, 0)
}

// lostWork returns the stopped allocations of a group that lost their place, of those
// that have no successor. before is nil when nothing was kept.
func lostWork(stopped []NodeAlloc, before *GroupBefore, count int, isBatch bool, allocs []*api.AllocationListStub) []NodeAlloc {
	if len(stopped) == 0 {
		return nil
	}
	newest, runs := map[string]uint64{}, map[int]bool{}
	for _, a := range allocs {
		if a.TaskGroup != stopped[0].Group {
			continue
		}
		newest[a.Name] = max(newest[a.Name], a.CreateIndex)
		if isWorking(a.DesiredStatus, a.ClientStatus) {
			count--
		} else if !isBatch || a.DesiredStatus != api.AllocDesiredStatusRun || a.ClientStatus != api.AllocClientStatusComplete {
			continue // batch work that is done keeps its name
		}
		runs[nameIndex(a.Name)] = true
	}
	left := slices.DeleteFunc(slices.Clone(stopped), func(a NodeAlloc) bool { return newest[a.Name] > a.CreateIndex })
	return left[:max(min(len(left)-before.spare(left, runs), count), 0)]
}

func countOf(job *api.Job, group string) int {
	for _, tg := range job.TaskGroups {
		if tg.Name != nil && *tg.Name == group && tg.Count != nil {
			return *tg.Count
		}
	}
	return 0
}

var nameEnd = regexp.MustCompile(`\[(\d+)\]$`)

// nameIndex is the number at the end of the name of an allocation, -1 without one.
func nameIndex(name string) int {
	if m := nameEnd.FindStringSubmatch(name); m != nil {
		if i, err := strconv.Atoi(m[1]); err == nil {
			return i
		}
	}
	return -1
}

func findBefore(before []GroupBefore, a NodeAlloc) *GroupBefore {
	i := slices.IndexFunc(before, func(b GroupBefore) bool {
		return b.Namespace == a.Namespace && b.JobID == a.JobID && b.Group == a.Group
	})
	if i < 0 {
		return nil
	}
	return &before[i]
}

// drainMark says in the status that a drain of the node is about to start.
type drainMark struct {
	isSet bool
	last  time.Time // when the last drain before it started, zero without one
}

func (m drainMark) put(doc map[string]any) {
	if m.isSet {
		doc["lastDrain"] = m.last.UTC().Format(time.RFC3339Nano)
	}
}

func readDrainMark(doc map[string]any) drainMark {
	s, isSet := doc["lastDrain"].(string)
	last, _ := time.Parse(time.RFC3339Nano, s)
	return drainMark{isSet: isSet, last: last}
}

// drain starts the drain of a node, and returns when it started. It sets before to what
// to keep of the work and mark, and writes both down first: put sets them in the status.
// Without that write the drain does not start. With a mark that is set already, a drain
// that began since then is the one it was set for.
func (r *Reconciler) drain(ctx context.Context, obj *api.CustomObject, nodeID string, spec *groupSpec, mark *drainMark,
	before *[]GroupBefore, put func(status map[string]any)) (time.Time, error) {

	d, err := r.Nodes.Detail(ctx, nodeID)
	if err != nil {
		return time.Time{}, err
	}
	if mark.isSet && !d.DrainStarted.Equal(mark.last) {
		return d.DrainStarted, nil
	}
	if *before, err = r.Nodes.Before(ctx, d.Allocs); err != nil {
		// The drain goes on: without it, each allocation needs a successor.
		r.log.Warn("reading the work of a node before its drain failed", "node", nodeID, "error", err)
	}
	*mark = drainMark{isSet: true, last: d.DrainStarted}
	if err := r.writeStatus(ctx, obj, put); err != nil {
		return time.Time{}, err
	}
	return r.now(), r.Nodes.Drain(ctx, nodeID, spec.drainDeadline())
}

func beforeDocs(before []GroupBefore) []any {
	docs := make([]any, 0, len(before))
	for _, b := range before {
		docs = append(docs, map[string]any{"namespace": b.Namespace, "job": b.JobID, "group": b.Group, "count": b.Count,
			"free": b.Free, "waited": b.Waited})
	}
	return docs
}

func readBefore(v any) []GroupBefore {
	numbers := func(v any) []int {
		var out []int
		list, _ := v.([]any)
		for _, x := range list {
			if f, ok := x.(float64); ok {
				out = append(out, int(f))
			}
		}
		return out
	}
	list, _ := v.([]any)
	var before []GroupBefore
	for _, item := range list {
		d, _ := item.(map[string]any)
		str := func(k string) string { s, _ := d[k].(string); return s }
		count, _ := d["count"].(float64)
		before = append(before, GroupBefore{Namespace: str("namespace"), JobID: str("job"), Group: str("group"), Count: int(count),
			Free: numbers(d["free"]), Waited: numbers(d["waited"])})
	}
	return before
}
