// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bacanoo-io/norca/norca/api"
)

// The work that a drain leaves without a place. At the deadline of a drain, and
// for a healthy service before it, the scheduler stops the allocations of the node
// and looks for another place. Without one the work waits, stopped, until
// a place comes up: a node that takes work again. An allocation can also run
// on when the drain is complete: its evaluation is still to come, or its job waits
// for an approval. Either way the drain is not finished, and the instance is not
// deleted for it: the node is given back, and the work that waits starts on it
// again.
//
// The operator asks the servers before the drain (drain_plan.go), so this is for a
// place that was lost in between, and for servers that do not know the question.
//
// A replacement that ends so, or that is given up because of the answer of the
// servers, is remembered in status.rollout.workLeft, because the new node was there
// already and was no place for the work either: a new node at each try would be
// bought and removed again, up to four times a day, for ever. While the node is
// remembered
//
//   - RollBlocked is True and names the node and its allocations;
//   - it is not tried again; its hard limit ends that;
//   - a scale down does not choose it, so the new node of the failed try, or
//     another node, goes and not the one that can't.
//
// The servers are asked for the node again every askAgain. It is forgotten when they
// say that all of its work has another place, when none of the work is on the node or
// waits any more, when the node is not outdated any more, and when the template or
// rolling.generation changed: another template may make a node with room for the work.
//
// With servers that do not know the question nobody sees that a place came up. A node
// whose work was stopped is remembered on: each try would stop it once more. One whose
// work ran on is tried again when the backoff ends, after the other outdated nodes, and
// without a new node first when it had one: its instance is replaced once it is empty.
//
// A replacement without a new node first (max_surge = 0) does not look at the work
// that was stopped: its new node, which may take it, comes after the instance is
// deleted.

// reasonDrainStuck is the reason of a backoff after a drain that hung, was
// stopped, or left work on its node.
const reasonDrainStuck = "DrainStuck"

// placeWait is how long the work a drain stopped may be without a place before
// the node is given back.
const placeWait = time.Minute

// askAgain is how long the answer of the servers for a remembered node counts.
const askAgain = 10 * time.Minute

// leftNode is a node whose replacement left work on it.
type leftNode struct {
	Instance string // the provider's ID
	Node     string
	NodeName string
	Template string // templateOf the group at the time
	Surged   bool   // the new node was there, and was no place for the work
	Stopped  bool   // the drain stopped the work
	Allocs   []NodeAlloc
	Before   []GroupBefore // of the work, before the drain that stopped it
	// Asked is when the servers said that the work has no other place, zero when
	// they did not; Hidden is the number of allocations they did not name, Why
	// their reasons.
	Asked  time.Time
	Hidden int
	Why    string
}

// hold is what the servers said.
func (n *leftNode) hold(plan *DrainPlan, now time.Time) {
	n.Allocs, n.Hidden, n.Why, n.Asked, n.Stopped, n.Before = plan.allocs(), plan.Hidden, plan.why(), now, false, nil
}

func (n *leftNode) message() string {
	if !n.Asked.IsZero() {
		return noPlace(n.NodeName, n.Allocs, n.Hidden, n.Why)
	}
	return workLeft(n.NodeName, n.Allocs, n.Stopped)
}

// templateOf names what a new node of the group is made of.
func templateOf(spec *groupSpec) string {
	return fmt.Sprintf("%s/%d", spec.templateRevision(), spec.Rolling.Generation)
}

func leftDocs(left []leftNode) []any {
	docs := make([]any, 0, len(left))
	for _, n := range left {
		d := map[string]any{"instance": n.Instance, "node": n.Node, "nodeName": n.NodeName,
			"template": n.Template, "surged": n.Surged, "stopped": n.Stopped, "allocs": allocDocs(n.Allocs)}
		if !n.Asked.IsZero() {
			d["asked"], d["hidden"], d["why"] = n.Asked.UTC().Format(time.RFC3339), n.Hidden, n.Why
		}
		if len(n.Before) > 0 {
			d["before"] = beforeDocs(n.Before)
		}
		docs = append(docs, d)
	}
	return docs
}

func readLeft(rollout map[string]any) []leftNode {
	str := func(d map[string]any, k string) string { s, _ := d[k].(string); return s }
	list, _ := rollout["workLeft"].([]any)
	var left []leftNode
	for _, item := range list {
		d, _ := item.(map[string]any)
		n := leftNode{Instance: str(d, "instance"), Node: str(d, "node"), NodeName: str(d, "nodeName"),
			Template: str(d, "template"), Allocs: readAllocs(d["allocs"]), Before: readBefore(d["before"]), Why: str(d, "why")}
		n.Asked, _ = time.Parse(time.RFC3339, str(d, "asked"))
		hidden, _ := d["hidden"].(float64)
		n.Hidden = int(hidden)
		n.Surged, _ = d["surged"].(bool)
		n.Stopped, _ = d["stopped"].(bool)
		if n.Instance != "" && len(n.Allocs)+n.Hidden > 0 {
			left = append(left, n)
		}
	}
	return left
}

func allocDocs(allocs []NodeAlloc) []any {
	docs := make([]any, 0, len(allocs))
	for _, a := range allocs {
		d := map[string]any{"id": a.ID, "namespace": a.Namespace, "job": a.JobID, "group": a.Group,
			"name": a.Name, "createIndex": a.CreateIndex}
		if a.Quota != "" {
			d["quota"] = a.Quota
		}
		docs = append(docs, d)
	}
	return docs
}

func readAllocs(v any) []NodeAlloc {
	str := func(d map[string]any, k string) string { s, _ := d[k].(string); return s }
	list, _ := v.([]any)
	var allocs []NodeAlloc
	for _, item := range list {
		d, _ := item.(map[string]any)
		index, _ := d["createIndex"].(float64) // exact up to 2^53
		a := NodeAlloc{ID: str(d, "id"), Namespace: str(d, "namespace"), JobID: str(d, "job"), Group: str(d, "group"),
			Name: str(d, "name"), CreateIndex: uint64(index), Quota: str(d, "quota")}
		allocs = append(allocs, a)
	}
	return allocs
}

// left returns what is remembered of the instance, or nil.
func (ro *rollout) left(instance string) *leftNode {
	for i := range ro.Left {
		if ro.Left[i].Instance == instance {
			return &ro.Left[i]
		}
	}
	return nil
}

// setLeft remembers the node of a replacement that left work on it, and returns what
// it remembers.
func (ro *rollout) setLeft(spec *groupSpec, m *replacement, allocs []NodeAlloc, stopped bool) *leftNode {
	n := leftNode{Instance: m.Instance, Node: m.Node, NodeName: m.NodeName, Template: templateOf(spec), Surged: m.Surge, Stopped: stopped,
		Allocs: allocs, Before: m.Before}
	if old := ro.left(m.Instance); old != nil {
		n.Surged = n.Surged || old.Surged
		*old = n
		return old
	}
	ro.Left = append(ro.Left, n)
	return &ro.Left[len(ro.Left)-1]
}

// forgetLeft forgets the nodes that are gone, without the work that was left, or whose
// work has another place by the answer of the servers, and all when the template
// changed or nothing is replaced.
func (r *Reconciler) forgetLeft(ctx context.Context, spec *groupSpec, o *observed, ro *rollout, now time.Time) {
	template, plans := templateOf(spec), 0
	kept := ro.Left[:0:0]
	for _, n := range ro.Left {
		if !r.isOver(ctx, spec, o, ro, &n, template, &plans, now) {
			kept = append(kept, n)
		}
	}
	ro.Left = kept
}

// isOver reports a remembered node to forget. It counts the questions in plans.
func (r *Reconciler) isOver(ctx context.Context, spec *groupSpec, o *observed, ro *rollout, n *leftNode, template string,
	plans *int, now time.Time) bool {

	if !spec.Enforce || n.Template != template || o.find(n.Instance) == nil {
		return true
	}
	d, err := r.Nodes.Detail(ctx, n.Node)
	if err != nil {
		return false // looked at again
	}
	if n.Stopped {
		waiting, err := r.Nodes.Unplaced(ctx, n.Allocs, n.Before)
		if err != nil || len(waiting) > 0 {
			return false
		}
	}
	// An allocation that was started again or updated has another ID.
	if n.Hidden == 0 && !slices.ContainsFunc(d.Allocs, func(a NodeAlloc) bool {
		return slices.ContainsFunc(n.Allocs, func(b NodeAlloc) bool {
			return a.Namespace == b.Namespace && a.JobID == b.JobID && a.Group == b.Group
		})
	}) {
		return true
	}
	if ro.find(n.Instance) != nil || now.Sub(n.Asked) < askAgain || *plans == maxPlans {
		return false
	}
	*plans++
	plan, err := r.askDrainPlan(ctx, n.Node)
	switch {
	case err != nil:
		*plans = maxPlans // the next look asks again
		r.log.Warn("asking whether the work of a node has another place failed", "node", n.Node, "error", err)
	case plan == nil: // older servers
	case plan.isFree():
		return true
	default:
		n.hold(plan, now)
	}
	return false
}

// keepLeft forgets the ready nodes that are neither outdated nor being replaced.
func (ro *rollout) keepLeft(outdated []outdatedNode, o *observed) {
	ro.Left = slices.DeleteFunc(ro.Left, func(n leftNode) bool {
		inst := o.find(n.Instance)
		if inst == nil {
			return true
		}
		return o.nodeOf[instanceKey(*inst)].Ready && ro.find(n.Instance) == nil &&
			!slices.ContainsFunc(outdated, func(c outdatedNode) bool { return c.inst.ID == n.Instance })
	})
}

// leftMessage is the message of RollBlocked for the nodes.
func leftMessage(left []leftNode) string {
	parts := make([]string, 0, len(left))
	for _, n := range left {
		parts = append(parts, n.message())
	}
	return strings.Join(parts, "; ")
}

// leftReason is the reason of RollBlocked for the nodes: NoOtherPlace when no drain
// touched their work.
func leftReason(left []leftNode) string {
	if slices.ContainsFunc(left, func(n leftNode) bool { return n.Asked.IsZero() }) {
		return reasonDrainStuck
	}
	return reasonNoPlace
}

// isComplete reports a node whose last drain ended by itself. Work may be left.
func isComplete(d *NodeDetail) bool {
	return !d.Draining && d.LastDrain == string(api.DrainStatusComplete)
}

// workLeft says what a drain left without a place: allocations that it stopped, or
// that run on.
func workLeft(node string, allocs []NodeAlloc, stopped bool) string {
	if stopped {
		return fmt.Sprintf("the drain of node %s stopped %d allocations that have no other place (%s)%s", node, len(allocs), allocNames(allocs),
			quotaHint(allocs))
	}
	return fmt.Sprintf("after the drain of node %s %d allocations still run on it (%s)", node, len(allocs), allocNames(allocs))
}

// quotaHint says what to do for work that waits for a quota: no node helps it.
func quotaHint(allocs []NodeAlloc) string {
	var quotas []string
	for _, a := range allocs {
		if a.Quota != "" && !slices.Contains(quotas, a.Quota) {
			quotas = append(quotas, a.Quota)
		}
	}
	if len(quotas) == 0 {
		return ""
	}
	return fmt.Sprintf(", as the quota %s is full: raise it, or lower the count of work that it covers", strings.Join(quotas, ", "))
}

// allocNames names the first allocations.
func allocNames(allocs []NodeAlloc) string {
	const most = 5
	names := make([]string, 0, most+1)
	for i, a := range allocs {
		if i == most {
			names = append(names, fmt.Sprintf("%d more", len(allocs)-most))
			break
		}
		names = append(names, fmt.Sprintf("%s of job %s", a.ID, a.JobID))
	}
	return strings.Join(names, ", ")
}
