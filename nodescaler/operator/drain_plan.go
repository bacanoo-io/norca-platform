// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/bacanoo-io/norca/norca/api"
)

// The question before a drain. A drain stops the work of its node at the deadline
// also when it has no other place, and the work is down until the node is given
// back. So the operator asks the servers first which allocations of the node would
// have no other place (Nodes().DrainPlan): the answer is made with the checks of the
// scheduler, and it reserves nothing.
//
//   - A scale down asks for the nodes in the order of its choice, and drains the
//     first one whose work has another place. The list of the autoscaler
//     (scaledown_list.go) is made with the same checks; the question is a second look
//     at it. A node on which nothing runs is asked for too: only the servers know the
//     failed work that waits for its reschedule delay and needs a place.
//   - A replacement with a new node first asks when the new node is ready, since that
//     one may be the place. Without another place the old node is given back, remembered
//     and asked for again later (rollout_left.go). At its hard limit a node is drained
//     without the question.
//   - The deletion of a group asks once all nodes of the group are out of service, and
//     keeps the instances whose work has no other place (deletion.go).
//
// The servers count the work on nodes that drain already, and on ineligible nodes with
// the mark norca.lb.leaving (edge.go): it takes its places first. So each node is drained
// or marked before the servers are asked for the next one. A node tells them its mark
// some seconds later, and no other node is asked for until then.
//
// An error, a timeout or an answer that is not complete is no "yes". Servers that do
// not know the question leave the operator with what it sees itself: distinct_hosts
// before the drain (Replaceable), and the work that the drain stopped after it. The
// second look after the drain is made always: a place can be lost in between.

const (
	// planTimeout is how long the operator waits for an answer. The servers begin
	// theirs after 5 seconds at most, and end it after 10 more.
	planTimeout = 20 * time.Second

	// maxPlans is how many nodes are asked for at one look of a scale down and of a
	// rollout, and maxDeletionPlans at one of a deletion.
	maxPlans         = 5
	maxDeletionPlans = 20

	// reasonNoPlace is the reason of a node that is not drained because its work has
	// no other place.
	reasonNoPlace = "NoOtherPlace"
)

// ErrNoDrainPlan is returned by servers that do not know the question.
var ErrNoDrainPlan = errors.New("the servers do not know the drain plan of a node")

// errUnheard is the answer of a new leader that has not heard yet of the nodes that would take
// the work. It ends when the leader has waited for their first heartbeats, for a time that the
// operator does not know: failover_heartbeat_ttl, or longer with many clients.
var errUnheard = errors.New("the leader of the servers is new and has not heard yet of the nodes that would take the work")

// DrainPlan is the work of a node without another place.
type DrainPlan struct {
	Unplaced []PlannedAlloc
	// Hidden is the number of the ones in namespaces that the token may not read.
	Hidden int
	// Unchecked is the number of allocations the servers did not get to, and of those with a
	// place only on nodes of which their new leader has not heard yet. Unheard are the latter.
	Unchecked, Unheard int
}

// PlannedAlloc is an allocation without another place.
type PlannedAlloc struct {
	NodeAlloc
	Why string // empty when no other node is there for its job
}

// DrainPlan implements NodeLister.
func (n *APINodes) DrainPlan(ctx context.Context, nodeID string) (*DrainPlan, error) {
	answer, _, err := n.Client.Nodes().DrainPlan(nodeID, (&api.QueryOptions{}).WithContext(ctx))
	switch {
	case isUnknownCall(err):
		return nil, ErrNoDrainPlan
	case isNotFound(err):
		return nil, ErrNodeNotFound
	case err != nil:
		return nil, err
	}
	plan := &DrainPlan{Unchecked: answer.Unchecked, Unheard: answer.Unheard}
	for _, a := range answer.Unplaced {
		p := PlannedAlloc{NodeAlloc: NodeAlloc{ID: a.ID, Namespace: a.Namespace, JobID: a.JobID, Group: a.TaskGroup, Name: a.Name}}
		switch {
		case a.Kind == api.NodeDrainPlanVersionHeld:
			p.Why = "its job waits for a promotion or an approval"
		case a.Reason != "":
			p.Why = fmt.Sprintf("%s on %d nodes", a.Reason, a.Nodes)
		}
		plan.Unplaced = append(plan.Unplaced, p)
	}
	for _, count := range answer.Hidden {
		plan.Hidden += count
	}
	return plan, nil
}

// isUnknownCall reports the answer of servers without the question: an agent takes the
// path for the ID of a node, and a server does not find the method of a newer agent.
func isUnknownCall(err error) bool {
	ue, ok := errors.AsType[api.UnexpectedResponseError](err)
	return ok && ue.StatusCode() == http.StatusInternalServerError &&
		(strings.Contains(ue.Body(), "UUID must be 36 characters") || strings.Contains(ue.Body(), "can't find method"))
}

// askDrainPlan asks for the node: nil when the servers do not know the question. An
// answer that is not complete and names no work is an error.
func (r *Reconciler) askDrainPlan(ctx context.Context, nodeID string) (*DrainPlan, error) {
	ctx, cancel := context.WithTimeout(ctx, planTimeout)
	defer cancel()
	plan, err := r.Nodes.DrainPlan(ctx, nodeID)
	switch {
	case errors.Is(err, ErrNoDrainPlan):
		return nil, nil
	case err != nil:
		return nil, err
	case plan.isFree() && plan.Unheard > 0:
		return nil, errUnheard
	case plan.isFree() && plan.Unchecked > 0:
		return nil, fmt.Errorf("the servers did not look at %d allocations of the node in their time", plan.Unchecked)
	}
	return plan, nil
}

// isMarkLate reports a node that leaves the load balancers and whose mark the servers do
// not have yet.
func (r *Reconciler) isMarkLate(ctx context.Context, nodeID string) bool {
	d, err := r.Nodes.Detail(ctx, nodeID)
	return err == nil && !d.Draining && d.Meta[MetaLeaving] != "true"
}

// isFree reports a plan without work that has no other place. A nil plan is no answer,
// and does not hold the node.
func (p *DrainPlan) isFree() bool { return p == nil || len(p.Unplaced)+p.Hidden == 0 }

// allocs returns the allocations that the plan names.
func (p *DrainPlan) allocs() []NodeAlloc {
	out := make([]NodeAlloc, 0, len(p.Unplaced))
	for _, a := range p.Unplaced {
		out = append(out, a.NodeAlloc)
	}
	return out
}

// why says for what the servers refuse the work: each reason once, a few of them.
func (p *DrainPlan) why() string {
	const most = 3
	var reasons []string
	for _, a := range p.Unplaced {
		if a.Why == "" || slices.Contains(reasons, a.Why) {
			continue
		}
		if len(reasons) == most {
			reasons = append(reasons, "...")
			break
		}
		reasons = append(reasons, a.Why)
	}
	return strings.Join(reasons, ", ")
}

// noPlace says what keeps a node from being drained.
func noPlace(node string, allocs []NodeAlloc, hidden int, why string) string {
	var parts []string
	if len(allocs) > 0 {
		parts = append(parts, allocNames(allocs))
	}
	if hidden > 0 {
		parts = append(parts, fmt.Sprintf("%d in namespaces the operator may not read", hidden))
	}
	text := fmt.Sprintf("node %s is not drained: %d of its allocations have no other place (%s)", node, len(allocs)+hidden, strings.Join(parts, ", "))
	if why != "" {
		text += ": " + why
	}
	return text
}
