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
// A replacement that ends so is remembered in status.rollout.workLeft, because the
// new node was there already and was no place for the work either: a new node at
// each try would be bought and removed again, up to four times a day, for ever.
// While the node is remembered
//
//   - RollBlocked is True and names the node and its allocations;
//   - a node whose work was stopped is not tried again: each try would stop it
//     once more. One whose work ran on is, when the backoff ends, after the
//     other outdated nodes, and without a new node first when it had one: its
//     instance is replaced once it is empty;
//   - a scale down does not choose it, so the new node of the failed try, or
//     another node, goes and not the one that can't.
//
// It is forgotten when none of the work is on the node or waits any more, when the
// node is not outdated any more, and when the template or rolling.generation
// changed: another template may make a node with room for the work.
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

// leftNode is a node whose replacement left work on it.
type leftNode struct {
	Instance string // the provider's ID
	Node     string
	NodeName string
	Template string // templateOf the group at the time
	Surged   bool   // the new node was there, and was no place for the work
	Stopped  bool   // the drain stopped the work
	Allocs   []NodeAlloc
}

// templateOf names what a new node of the group is made of.
func templateOf(spec *groupSpec) string {
	return fmt.Sprintf("%s/%d", spec.templateRevision(), spec.Rolling.Generation)
}

func leftDocs(left []leftNode) []any {
	docs := make([]any, 0, len(left))
	for _, n := range left {
		docs = append(docs, map[string]any{"instance": n.Instance, "node": n.Node, "nodeName": n.NodeName,
			"template": n.Template, "surged": n.Surged, "stopped": n.Stopped, "allocs": allocDocs(n.Allocs)})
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
			Template: str(d, "template"), Allocs: readAllocs(d["allocs"])}
		n.Surged, _ = d["surged"].(bool)
		n.Stopped, _ = d["stopped"].(bool)
		if n.Instance != "" && len(n.Allocs) > 0 {
			left = append(left, n)
		}
	}
	return left
}

func allocDocs(allocs []NodeAlloc) []any {
	docs := make([]any, 0, len(allocs))
	for _, a := range allocs {
		docs = append(docs, map[string]any{"id": a.ID, "namespace": a.Namespace, "job": a.JobID, "group": a.Group,
			"name": a.Name, "createIndex": a.CreateIndex})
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
		allocs = append(allocs, NodeAlloc{ID: str(d, "id"), Namespace: str(d, "namespace"), JobID: str(d, "job"), Group: str(d, "group"),
			Name: str(d, "name"), CreateIndex: uint64(index)})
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

// setLeft remembers the node of a replacement that left work on it.
func (ro *rollout) setLeft(spec *groupSpec, m *replacement, allocs []NodeAlloc, stopped bool) {
	n := leftNode{Instance: m.Instance, Node: m.Node, NodeName: m.NodeName, Template: templateOf(spec), Surged: m.Surge, Stopped: stopped,
		Allocs: allocs}
	if old := ro.left(m.Instance); old != nil {
		n.Surged = n.Surged || old.Surged
		*old = n
		return
	}
	ro.Left = append(ro.Left, n)
}

// forgetLeft forgets the nodes that are gone or without the work that was left,
// and all when the template changed or nothing is replaced.
func (r *Reconciler) forgetLeft(ctx context.Context, spec *groupSpec, o *observed, ro *rollout) {
	template := templateOf(spec)
	ro.Left = slices.DeleteFunc(ro.Left, func(n leftNode) bool {
		if !spec.Enforce || n.Template != template || o.find(n.Instance) == nil {
			return true
		}
		d, err := r.Nodes.Detail(ctx, n.Node)
		if err != nil {
			return false // looked at again
		}
		waiting, err := r.Nodes.Unplaced(ctx, n.Allocs)
		if err != nil || n.Stopped && len(waiting) > 0 {
			return false
		}
		// An allocation that was started again or updated has another ID.
		return !slices.ContainsFunc(d.Allocs, func(a NodeAlloc) bool {
			return slices.ContainsFunc(n.Allocs, func(b NodeAlloc) bool {
				return a.Namespace == b.Namespace && a.JobID == b.JobID && a.Group == b.Group
			})
		})
	})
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
		parts = append(parts, workLeft(n.NodeName, n.Allocs, n.Stopped))
	}
	return strings.Join(parts, "; ")
}

// isComplete reports a node whose last drain ended by itself. Work may be left.
func isComplete(d *NodeDetail) bool {
	return !d.Draining && d.LastDrain == string(api.DrainStatusComplete)
}

// workLeft says what a drain left without a place: allocations that it stopped, or
// that run on.
func workLeft(node string, allocs []NodeAlloc, stopped bool) string {
	if stopped {
		return fmt.Sprintf("the drain of node %s stopped %d allocations that have no other place (%s)", node, len(allocs), allocNames(allocs))
	}
	return fmt.Sprintf("after the drain of node %s %d allocations still run on it (%s)", node, len(allocs), allocNames(allocs))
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
