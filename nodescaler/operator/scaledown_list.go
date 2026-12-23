// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import "time"

// The nodes that the autoscaler lets go. The autoscaler asks the checks of the
// scheduler whether the work of a node has another place. Before it lowers the scale it writes the nodes it found free to go into
// status.scaleDownNodes: the scale they are for, the time, and a few nodes. The operator
// chooses among them by its own rules, and drains no other node for that scale: one
// allocation that can't move keeps its node, not the whole group.
//
// The list is a hint of the moment, and the operator asks the servers again before it
// drains a node of it (drain_plan.go). For another scale (a person lowered it further)
// it does not count, and the operator chooses as without one. When it is older than
// listAge (the operator was away, or the clocks are apart), every node may go whose work
// has another place by the answer of the servers, and none without an answer: the
// autoscaler makes a new list with its next try.

const (
	// listAge is how long the list of the autoscaler counts.
	listAge = 10 * time.Minute

	// supportsKey is the status field that says what of the status this operator
	// follows: the autoscaler writes a list only when it is there.
	supportsKey       = "supports"
	scaleDownNodesKey = "scaleDownNodes"
)

// supported is status.supports.
func supported() []any { return []any{scaleDownNodesKey} }

// scaleDownList is what the list of the autoscaler says for a scale.
type scaleDownList struct {
	ids    []string // the nodes that may go, when the list counts
	counts bool     // only these nodes may go
	isOld  bool     // it is for the scale, but too old
}

// nodesToChoose reads the list of the autoscaler for the scale.
func nodesToChoose(status map[string]any, want int64, now time.Time) scaleDownList {
	list, ok := status[scaleDownNodesKey].(map[string]any)
	if !ok {
		return scaleDownList{}
	}
	replicas, ok := list["replicas"].(float64)
	if !ok || int64(replicas) != want {
		return scaleDownList{}
	}
	text, _ := list["time"].(string)
	at, err := time.Parse(time.RFC3339, text)
	if err != nil || now.Sub(at) > listAge {
		return scaleDownList{isOld: true}
	}
	nodes, _ := list["nodes"].([]any)
	ids := []string{}
	for _, raw := range nodes {
		node, _ := raw.(map[string]any)
		if id, _ := node["id"].(string); id != "" {
			ids = append(ids, id)
		}
	}
	return scaleDownList{ids: ids, counts: true}
}
