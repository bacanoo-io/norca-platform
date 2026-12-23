// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/bacanoo-io/norca/norca/api"
)

// The work that a drain leaves on a node. The scheduler stops an allocation of a
// drained node only when it has another place for it, so a drain can end at its
// deadline as complete with allocations that run on. Such a node is not
// drained: its instance is not deleted.
//
// A replacement that ends so is remembered in status.rollout.workLeft, because the
// new node was there already and was no place for the work either: a new node at
// each try would be bought and removed again, up to four times a day, for ever.
// While the node is remembered
//
//   - RollBlocked is True and names the node and its allocations;
//   - it is tried again when the backoff ends, after the other outdated nodes,
//     and without a new node first when it had one: its instance is replaced
//     once it is empty;
//   - a scale down does not choose it, so the new node of the failed try, or
//     another node, goes and not the one that can't.
//
// It is forgotten when none of the work is on the node any more, when the node
// is not outdated any more, and when the template or rolling.generation
// changed: another template may make a node with room for the work.

// reasonDrainStuck is the reason of a backoff after a drain that hung, was
// stopped, or left work on its node.
const reasonDrainStuck = "DrainStuck"

// leftNode is a node whose replacement left work on it.
type leftNode struct {
	Instance string // the provider's ID
	Node     string
	NodeName string
	Template string // templateOf the group at the time
	Surged   bool   // the new node was there, and was no place for the work
	Allocs   []NodeAlloc
}

// templateOf names what a new node of the group is made of.
func templateOf(spec *groupSpec) string {
	return fmt.Sprintf("%s/%d", spec.templateRevision(), spec.Rolling.Generation)
}

func leftDocs(left []leftNode) []any {
	docs := make([]any, 0, len(left))
	for _, n := range left {
		allocs := make([]any, 0, len(n.Allocs))
		for _, a := range n.Allocs {
			allocs = append(allocs, map[string]any{"id": a.ID, "namespace": a.Namespace, "job": a.JobID, "group": a.Group})
		}
		docs = append(docs, map[string]any{"instance": n.Instance, "node": n.Node, "nodeName": n.NodeName,
			"template": n.Template, "surged": n.Surged, "allocs": allocs})
	}
	return docs
}

func readLeft(rollout map[string]any) []leftNode {
	str := func(d map[string]any, k string) string { s, _ := d[k].(string); return s }
	list, _ := rollout["workLeft"].([]any)
	var left []leftNode
	for _, item := range list {
		d, _ := item.(map[string]any)
		n := leftNode{Instance: str(d, "instance"), Node: str(d, "node"), NodeName: str(d, "nodeName"), Template: str(d, "template")}
		n.Surged, _ = d["surged"].(bool)
		allocs, _ := d["allocs"].([]any)
		for _, raw := range allocs {
			a, _ := raw.(map[string]any)
			n.Allocs = append(n.Allocs, NodeAlloc{ID: str(a, "id"), Namespace: str(a, "namespace"), JobID: str(a, "job"), Group: str(a, "group")})
		}
		if n.Instance != "" && len(n.Allocs) > 0 {
			left = append(left, n)
		}
	}
	return left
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
func (ro *rollout) setLeft(spec *groupSpec, m *replacement, allocs []NodeAlloc) {
	n := leftNode{Instance: m.Instance, Node: m.Node, NodeName: m.NodeName, Template: templateOf(spec), Surged: m.Surge, Allocs: allocs}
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
		// An allocation that was restarted or updated has another ID.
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
		parts = append(parts, workLeft(n.NodeName, n.Allocs))
	}
	return strings.Join(parts, "; ")
}

// isComplete reports a node whose last drain ended by itself. Work may be left.
func isComplete(d *NodeDetail) bool {
	return !d.Draining && d.LastDrain == string(api.DrainStatusComplete)
}

// workLeft says that a drain left work on the node.
func workLeft(node string, allocs []NodeAlloc) string {
	return fmt.Sprintf("after the drain of node %s %d allocations still run on it, they have no other place (%s)",
		node, len(allocs), allocNames(allocs))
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
