// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import "time"

// The nodes that the autoscaler lets go. The autoscaler can ask the checks of the
// scheduler whether the work of a node has another place, which the operator can't.
// Before it lowers the scale it writes the nodes it found free to go into
// status.scaleDownNodes: the scale they are for, the time, and a few nodes. The operator
// chooses among them by its own rules, and drains no other node for that scale: one
// allocation that can't move keeps its node, not the whole group.
//
// The list is a hint of the moment. For another scale (a person lowered it further), or
// when it is older than listAge (the operator was away), it does not count, and the
// operator chooses as without one. Whether the work really found a place is seen at the
// end of the drain (continueRemoval).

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

// nodesToChoose returns the IDs of the nodes that the autoscaler lets go for the scale;
// false without a list that counts.
func nodesToChoose(status map[string]any, want int64, now time.Time) ([]string, bool) {
	list, ok := status[scaleDownNodesKey].(map[string]any)
	if !ok {
		return nil, false
	}
	replicas, ok := list["replicas"].(float64)
	if !ok || int64(replicas) != want {
		return nil, false
	}
	text, _ := list["time"].(string)
	at, err := time.Parse(time.RFC3339, text)
	if err != nil || now.Sub(at) > listAge {
		return nil, false
	}
	nodes, _ := list["nodes"].([]any)
	ids := []string{}
	for _, raw := range nodes {
		node, _ := raw.(map[string]any)
		if id, _ := node["id"].(string); id != "" {
			ids = append(ids, id)
		}
	}
	return ids, true
}
