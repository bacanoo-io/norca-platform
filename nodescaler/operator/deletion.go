// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	provider "github.com/bacanoo-io/norca-platform/provider/node"
	"github.com/bacanoo-io/norca/norca/api"
	"github.com/bacanoo-io/norca/norca/controller"
)

// The deletion of a node group. The operator puts its finalizer on every group
// it creates instances for, so deleting the object only marks it; the
// operator then deals with the instances of the group by spec.deletion.policy:
//
//   - drain (the default): the nodes of all instances are made ineligible, and
//     the servers are asked for each whether its work has another place
//     (drain_plan.go). A node whose work has one is drained with the
//     drain_deadline of the scale down, and the instance is deleted once its
//     drain is complete and left no work on the node. Work without another place
//     runs on and holds the instance; it is asked for again every placeWait. An
//     instance whose node has not joined (or is down) is deleted at once;
//   - terminate: every instance is deleted at once, its allocations are
//     rescheduled when its node goes down;
//   - orphan: the instances stay, with the labels of the group, and only the
//     object goes. The orphan sweep reports them (orphans.go).
//
// With drain and terminate the deletion also waits for the instances of the
// requests the provider answered and its listing has not all shown
// (status.pendingRequests, pending.go), for the grace time of the listing
// (Config.ListGrace): it deals with each when the listing shows it, so the
// machine is deleted by the deletion of its group and not left for the orphan
// sweep, and its join record is kept until then (review finding CON-6k). It
// makes no request again; after the grace time such an instance counts as
// not there, and one that turns up later is an orphan.
//
// Once the provider lists no instance of the group, and the nodes of the
// deleted instances are down (and purged) or did not go down within downWait,
// the finalizer is removed and the object goes. A deletion that waits longer
// than deletion.drain_timeout (1 hour by default) raises the condition
// DeletionBlocked with what it waits for: a person changes the policy to
// terminate or orphan, which the operator picks up at once.

const (
	// Finalizer keeps a NodeGroup until the operator has dealt with its
	// instances.
	Finalizer = "norca.io/nodescaler"

	// CondDeletionBlocked is True while the deletion of a group has waited
	// longer than deletion.drain_timeout.
	CondDeletionBlocked = "DeletionBlocked"

	deletionDrain     = "drain"
	deletionOrphan    = "orphan"
	deletionTerminate = "terminate"
)

// deletionState is status.deletion: the policy being applied, when each
// instance was deleted (its node is waited for, up to downWait), what the
// deletion waits for, the work that the drains stopped and that has no other
// place, and the nodes that are not drained yet.
type deletionState struct {
	Policy  string
	Deleted map[string]time.Time // by the operator's name of the instance
	Waiting []string
	Left    map[string][]NodeAlloc // by node ID
	Held    map[string]*heldNode   // by node ID
	// Before is what was kept of the work before the drains (drain_before.go), by node ID.
	Before map[string][]GroupBefore
}

// heldNode is a node that the deletion took out of service and has not drained.
type heldNode struct {
	// Drained is when an earlier drain of the node ended: a drain that ended at
	// another time is of this deletion.
	Drained time.Time
	// Asked is when the servers said that its work has no other place, and Why
	// what they said.
	Asked time.Time
	Why   string
	// Leaving is when they said that it has one, and the node began to leave the
	// load balancers. They are not asked again.
	Leaving time.Time
	// isKept says that the status has it already.
	isKept bool
}

func readDeletion(status map[string]any) deletionState {
	d, _ := status["deletion"].(map[string]any)
	s := deletionState{Deleted: map[string]time.Time{}, Left: map[string][]NodeAlloc{}, Held: map[string]*heldNode{},
		Before: map[string][]GroupBefore{}}
	s.Policy, _ = d["policy"].(string)
	deleted, _ := d["deleted"].(map[string]any)
	for name, at := range deleted {
		if t, err := time.Parse(time.RFC3339, fmt.Sprint(at)); err == nil {
			s.Deleted[name] = t
		}
	}
	left, _ := d["workLeft"].(map[string]any)
	for id, allocs := range left {
		s.Left[id] = readAllocs(allocs)
	}
	before, _ := d["before"].(map[string]any)
	for id, groups := range before {
		s.Before[id] = readBefore(groups)
	}
	held, _ := d["notDrained"].(map[string]any)
	for id, raw := range held {
		doc, _ := raw.(map[string]any)
		h := &heldNode{isKept: true}
		h.Drained, _ = time.Parse(time.RFC3339Nano, fmt.Sprint(doc["drained"]))
		h.Asked, _ = time.Parse(time.RFC3339, fmt.Sprint(doc["asked"]))
		h.Why, _ = doc["why"].(string)
		h.Leaving, _ = time.Parse(time.RFC3339, fmt.Sprint(doc["leaving"]))
		s.Held[id] = h
	}
	return s
}

func (s deletionState) doc() map[string]any {
	deleted := map[string]any{}
	for name, at := range s.Deleted {
		deleted[name] = at.UTC().Format(time.RFC3339)
	}
	waiting := make([]any, 0, len(s.Waiting))
	for _, w := range s.Waiting {
		waiting = append(waiting, w)
	}
	d := map[string]any{"policy": s.Policy, "deleted": deleted, "waiting": waiting}
	if len(s.Left) > 0 {
		left := map[string]any{}
		for id, allocs := range s.Left {
			left[id] = allocDocs(allocs)
		}
		d["workLeft"] = left
	}
	if len(s.Before) > 0 {
		before := map[string]any{}
		for id, groups := range s.Before {
			before[id] = beforeDocs(groups)
		}
		d["before"] = before
	}
	if len(s.Held) > 0 {
		held := map[string]any{}
		for id, h := range s.Held {
			doc := map[string]any{}
			if !h.Drained.IsZero() {
				doc["drained"] = h.Drained.UTC().Format(time.RFC3339Nano)
			}
			if !h.Asked.IsZero() {
				doc["asked"], doc["why"] = h.Asked.UTC().Format(time.RFC3339), h.Why
			}
			if !h.Leaving.IsZero() {
				doc["leaving"] = h.Leaving.UTC().Format(time.RFC3339)
			}
			held[id] = doc
		}
		d["notDrained"] = held
	}
	return d
}

// deleteGroup deals with the instances of a group marked for deletion, and
// removes the finalizer when they are gone.
func (r *Reconciler) deleteGroup(ctx context.Context, obj *api.CustomObject) (time.Duration, error) {
	if !slices.Contains(obj.Finalizers, Finalizer) {
		return 0, nil
	}
	spec, err := decodeSpec(obj.Spec)
	if err != nil || spec.Provider == "" {
		// Nothing the operator could find: the object goes.
		if err != nil {
			r.log.Warn("the spec of a deleted node group is not readable; its instances are left", "group", obj.Name, "error", err)
		}
		return 0, r.release(ctx, obj)
	}
	policy := spec.deletionPolicy()
	if policy == deletionOrphan {
		r.log.Info("node group deleted, its instances are orphaned", "group", obj.Name, "provider", spec.Provider)
		return 0, r.release(ctx, obj)
	}

	now := r.now()
	prev := normalize(obj.Status)
	state := readDeletion(prev)
	if state.Policy != policy {
		r.event(ctx, obj, api.ObjectEventTypeNormal, "Deleting",
			fmt.Sprintf("the node group is deleted with the policy %s", policy))
	}
	state.Policy, state.Waiting = policy, nil

	group := spec.providerGroup()
	client, err := r.providers.client(ctx, spec.Provider, group)
	var pg *provider.Group
	if err == nil {
		pg, err = client.Group(ctx, group, spec.Node.Parameters)
	}
	if err != nil {
		state.Waiting = append(state.Waiting, fmt.Sprintf("provider %q: %v", spec.Provider, err))
		return r.deletionStatus(ctx, obj, spec, state, nil, nil, now)
	}
	o := r.observe(obj.Name, pg, prev, now)
	// The requests whose instances the listing has not all shown (pending.go):
	// those instances are instances of the group too, and are dealt with
	// once the listing shows them.
	pend := r.pending(obj.Name, prev, o.instances)
	nodes, err := r.Nodes.Nodes(ctx, spec.Datacenter, spec.Pool, spec.NodeClass)
	if err != nil {
		return 0, fmt.Errorf("listing the nodes of node group %s: %w", obj.Name, err)
	}
	strays := matchNodes(obj.Name, o, nodes, nil, nil)
	plans := 0
	if policy == deletionDrain {
		if !r.takeOut(ctx, obj, o, state) {
			plans = maxDeletionPlans // a node of the group could be taken for a place
		}
	} else {
		clear(state.Held)
	}

	for _, inst := range slices.Clone(o.instances) {
		name := instanceKey(inst)
		node, hasNode := o.nodeOf[name]
		if inst.State == provider.StateDeleting {
			state.Waiting = append(state.Waiting, "instance "+inst.ID+" is being deleted")
			continue
		}
		if policy == deletionDrain && isLive(inst) && hasNode && node.Ready {
			done, why := r.drainForDeletion(ctx, obj, spec, state, node, &plans)
			if !done {
				state.Waiting = append(state.Waiting, why)
				continue
			}
		}
		if err := client.Delete(ctx, group, inst.ID); err != nil {
			r.deletionFailed(ctx, obj, "deleting an instance failed", inst.ID, err)
			state.Waiting = append(state.Waiting, fmt.Sprintf("instance %s: %v", inst.ID, err))
			continue
		}
		o.drop(inst.ID)
		state.Deleted[name] = now
		how := "its node is drained"
		switch {
		case !hasNode:
			how = "its node had not joined"
		case !node.Ready:
			how = "its node is down"
		case policy == deletionTerminate:
			how = "policy terminate"
		}
		r.event(ctx, obj, api.ObjectEventTypeNormal, "InstanceDeleted",
			fmt.Sprintf("instance %s of the deleted node group is deleted (%s)", inst.ID, how))
		if hasNode && node.Ready {
			state.Waiting = append(state.Waiting, fmt.Sprintf("node %s of the deleted instance %s to go down", node.Name, inst.ID))
		}
	}

	// The nodes of the instances that are gone: purged once down, waited for
	// while up, up to downWait after their instance was deleted.
	for _, s := range strays {
		n := s.node
		deletedAt, ours := state.Deleted[n.Instance]
		switch {
		case !n.Ready && (ours || n.Group == obj.Name):
			if err := r.Nodes.Purge(ctx, n.ID); err != nil {
				r.deletionFailed(ctx, obj, "purging a node failed", n.ID, err)
				state.Waiting = append(state.Waiting, fmt.Sprintf("node %s: %v", n.Name, err))
			}
		case n.Ready && ours && now.Sub(deletedAt) < downWait:
			state.Waiting = append(state.Waiting, fmt.Sprintf("node %s of the deleted instance %s to go down", n.Name, n.Instance))
		case n.Ready && ours:
			r.log.Warn("the node of a deleted instance is still up, it is left as it is", "group", obj.Name, "node", n.ID)
		}
	}
	// The instances the provider answered a request with and its listing has
	// not shown: waited for within the grace time, so that they are deleted
	// here and their join records go with them. A deleted group makes no
	// request again; after the grace time they count as not there, as for the
	// scale, and one that turns up later is an orphan (orphans.go).
	for _, p := range pend {
		if p.overdue(now, r.cfg.ListGrace) {
			continue
		}
		state.Waiting = append(state.Waiting, fmt.Sprintf("%d instances of request %s that provider %q does not list yet (until %s)",
			p.unlisted(), r.requestID(obj.Name, p.Number), spec.Provider, p.At.Add(r.cfg.ListGrace).UTC().Format(time.RFC3339)))
	}
	// And the instances of a request the status does not know (its status
	// write was lost) whose nodes have joined: their join records say that
	// they are instances of the group (joinedOfUnknownRequest). They are
	// waited for in the same way, and the records stay meanwhile. The records
	// of instances that are gone are pruned as in a look at a live group.
	if r.cfg.Join != nil {
		live := pendingNames(r.cfg.Region, obj.Name, pend)
		for _, inst := range pg.Instances {
			live[instanceKey(inst)] = true
		}
		until := map[string]time.Time{}
		kept, err := r.cfg.Join.Prune(ctx, obj.Name, instancePrefix(r.cfg.Region, obj.Name), live,
			r.joinedOfUnknownRequest(obj.Name, prev, now, until))
		if err != nil {
			r.log.Warn("pruning the join records failed", "group", obj.Name, "error", err)
		}
		slices.Sort(kept)
		for _, name := range kept {
			if _, deleted := state.Deleted[name]; deleted {
				continue // listed and deleted here: its record goes with the group
			}
			state.Waiting = append(state.Waiting, fmt.Sprintf("instance %s, whose node has joined, that provider %q does not list yet (until %s)",
				name, spec.Provider, until[name].UTC().Format(time.RFC3339)))
		}
	}
	state.Waiting = uniq(state.Waiting)

	if len(state.Waiting) == 0 {
		for _, p := range pend {
			r.log.Warn("node group deleted while the provider never listed instances of a request; if they exist, the orphan sweep finds them",
				"group", obj.Name, "provider", spec.Provider, "request", r.requestID(obj.Name, p.Number), "instances", p.unlisted())
		}
		r.log.Info("node group deleted, its instances are gone", "group", obj.Name, "policy", policy)
		// The join records of the instances go with them. Orphaned
		// instances (above) keep theirs: their nodes go on renewing.
		if r.cfg.Join != nil {
			if err := r.cfg.Join.Forget(ctx, obj.Name, instancePrefix(r.cfg.Region, obj.Name)); err != nil {
				return 0, fmt.Errorf("dropping the join records of node group %s: %w", obj.Name, err)
			}
		}
		return 0, r.release(ctx, obj)
	}
	return r.deletionStatus(ctx, obj, spec, state, o, pend, now)
}

// takeOut makes the nodes of a deleted group ineligible that the deletion has not
// drained, before the servers are asked whether their work has another place: no node of
// the group is one. It reports whether all are, and whether the servers know of each node
// that leaves the load balancers: they count its work with the next question, whichever
// of the two comes first in the list of the provider.
func (r *Reconciler) takeOut(ctx context.Context, obj *api.CustomObject, o *observed, state deletionState) bool {
	isAll := true
	there := map[string]bool{}
	for _, inst := range o.instances {
		node, ok := o.nodeOf[instanceKey(inst)]
		if !isLive(inst) || !ok || !node.Ready {
			continue
		}
		there[node.ID] = true
		d, err := r.Nodes.Detail(ctx, node.ID)
		if err != nil {
			isAll = isAll && errors.Is(err, ErrNodeNotFound)
			continue // drainForDeletion reports it
		}
		held := state.Held[node.ID]
		if d.Draining || held == nil && isComplete(d) && !d.Eligible || held != nil && isComplete(d) && !d.DrainEnded.Equal(held.Drained) {
			delete(state.Held, node.ID) // its drain runs or ended
			continue
		}
		if held == nil {
			held = &heldNode{Drained: d.DrainEnded}
			state.Held[node.ID] = held
		}
		if !held.Leaving.IsZero() && d.Meta[MetaLeaving] != "true" {
			isAll = false
		}
		if !d.Eligible {
			continue
		}
		if isComplete(d) && !held.isKept {
			// Ineligible, it looks like a node that this deletion has drained: the
			// status has to know first that it is not.
			isAll = false
			continue
		}
		if err := r.Nodes.SetIneligible(ctx, node.ID); err != nil {
			r.deletionFailed(ctx, obj, "making a node ineligible failed", node.ID, err)
			isAll = false
		}
	}
	isGone := func(id string) bool { return !there[id] }
	maps.DeleteFunc(state.Held, func(id string, _ *heldNode) bool { return isGone(id) })
	maps.DeleteFunc(state.Before, func(id string, _ []GroupBefore) bool { return isGone(id) })
	return isAll
}

// drainForDeletion drains the node of an instance of a deleted group once its work
// has another place, and reports whether the drain is complete and left no work on
// the node, or what is waited for. It counts the questions to the servers in plans.
func (r *Reconciler) drainForDeletion(ctx context.Context, obj *api.CustomObject, spec *groupSpec, state deletionState, node Node,
	plans *int) (bool, string) {

	d, err := r.Nodes.Detail(ctx, node.ID)
	if errors.Is(err, ErrNodeNotFound) {
		return true, ""
	}
	if err != nil {
		r.deletionFailed(ctx, obj, "reading a node failed", node.ID, err)
		return false, fmt.Sprintf("node %s: %v", node.Name, err)
	}
	held, leaving := state.Held[node.ID], time.Unix(0, obj.DeletionTime)
	switch {
	case d.Draining:
		return false, fmt.Sprintf("the drain of node %s", node.Name)
	case held != nil && !held.Leaving.IsZero():
	case held != nil:
		if isFree, why := r.isFreeToGo(ctx, obj, node, held, plans); !isFree {
			return false, why
		}
	case isComplete(d) && !d.Eligible:
		// Drained, and not made eligible again since. Work without another place
		// (rollout_left.go) is waited for: the scheduler places it when one comes
		// up, so the drain is not started again.
		if len(d.Allocs) > 0 {
			return false, workLeft(node.Name, d.Allocs, false)
		}
		// The servers forget a stopped allocation after some time, so the status
		// remembers it.
		stopped := slices.Clone(state.Left[node.ID])
		for _, a := range d.Stopped {
			if !slices.ContainsFunc(stopped, func(b NodeAlloc) bool { return a.ID == b.ID }) {
				stopped = append(stopped, a)
			}
		}
		waiting, err := r.Nodes.Unplaced(ctx, stopped, state.Before[node.ID])
		if err != nil {
			r.deletionFailed(ctx, obj, "reading the work of a node failed", node.ID, err)
			return false, fmt.Sprintf("node %s: %v", node.Name, err)
		}
		if len(waiting) == 0 && d.isEnding(spec, d.DrainStarted, r.now()) {
			return false, fmt.Sprintf("%d allocations on the drained node %s to stop (%s)", len(d.Rest), node.Name, allocNames(d.Rest))
		}
		if len(waiting) == 0 {
			delete(state.Left, node.ID)
			delete(state.Before, node.ID)
			return true, ""
		}
		state.Left[node.ID] = waiting
		return false, workLeft(node.Name, waiting, true)
	}
	delete(state.Left, node.ID)
	// An edge node leaves the load balancers first (edge.go), without new
	// work meanwhile.
	if held != nil {
		if leaving = held.Leaving; leaving.IsZero() {
			leaving = r.now()
		}
	}
	if done, why := r.leaveTraffic(ctx, obj, spec, node.ID, node.Name, leaving, r.now()); !done {
		if d.Meta[MetaLeaving] != "true" {
			*plans = maxDeletionPlans // the servers do not have the mark yet (drain_plan.go)
		}
		if held != nil {
			held.Leaving = leaving
		}
		if d.Eligible {
			if err := r.Nodes.SetIneligible(ctx, node.ID); err != nil {
				r.deletionFailed(ctx, obj, "making a node ineligible failed", node.ID, err)
			}
		}
		return false, why
	}
	// A drain that began is found by state.Held (takeOut), not by a mark.
	var before []GroupBefore
	_, err = r.drain(ctx, obj, node.ID, spec, &drainMark{}, &before, func(status map[string]any) {
		delete(state.Before, node.ID)
		if len(before) > 0 && len(state.Before) < maxNodesBefore {
			state.Before[node.ID] = before
		}
		status["deletion"] = state.doc()
	})
	if err != nil {
		r.deletionFailed(ctx, obj, "starting a drain failed", node.ID, err)
		return false, fmt.Sprintf("node %s: %v", node.Name, err)
	}
	r.event(ctx, obj, api.ObjectEventTypeNormal, "DrainStarted",
		fmt.Sprintf("node %s of the deleted node group is drained (deadline %s)", node.Name, spec.drainDeadline()))
	return false, fmt.Sprintf("the drain of node %s", node.Name)
}

// isFreeToGo asks the servers whether the work of a node of a deleted group has another
// place, or says what is waited for. An answer counts for placeWait.
func (r *Reconciler) isFreeToGo(ctx context.Context, obj *api.CustomObject, node Node, held *heldNode, plans *int) (bool, string) {
	now := r.now()
	switch {
	case !held.Asked.IsZero() && now.Sub(held.Asked) < placeWait:
		return false, held.Why
	case *plans >= maxDeletionPlans && held.Why != "":
		return false, held.Why
	case *plans >= maxDeletionPlans:
		return false, fmt.Sprintf("the check whether the work of node %s has another place", node.Name)
	}
	*plans++
	plan, err := r.askDrainPlan(ctx, node.ID)
	switch {
	case errors.Is(err, ErrNodeNotFound): // the drain reports it
	case err != nil:
		*plans = maxDeletionPlans // the next look asks again
		r.deletionFailed(ctx, obj, "asking whether the work of a node has another place failed", node.ID, err)
		return false, fmt.Sprintf("node %s: %v", node.Name, err)
	case !plan.isFree():
		held.Asked, held.Why = now, "a place: "+noPlace(node.Name, plan.allocs(), plan.Hidden, plan.why())
		return false, held.Why
	}
	held.Asked, held.Why = time.Time{}, ""
	return true, ""
}

// deletionStatus writes what the deletion waits for, and DeletionBlocked
// once it has waited longer than deletion.drain_timeout. With what the
// provider lists (o), it writes the requests whose instances the listing has
// not all shown (pend) too; without, status.pendingRequests stays as it is.
func (r *Reconciler) deletionStatus(ctx context.Context, obj *api.CustomObject, spec *groupSpec, state deletionState,
	o *observed, pend []*pendingRequest, now time.Time) (time.Duration, error) {

	since := time.Unix(0, obj.DeletionTime)
	blocked := condition{Type: CondDeletionBlocked, Status: "False", Reason: "Deleting",
		Message: "waiting for " + strings.Join(state.Waiting, "; ")}
	if waited := now.Sub(since); waited > spec.drainTimeout() {
		blocked = condition{Type: CondDeletionBlocked, Status: "True", Reason: "DrainTimeout",
			Message: fmt.Sprintf("after %s still waiting for %s; set spec.deletion.policy to terminate or orphan",
				spec.drainTimeout(), strings.Join(state.Waiting, "; "))}
		if conditionStatusOf(normalize(obj.Status), CondDeletionBlocked) != "True" {
			r.event(ctx, obj, api.ObjectEventTypeWarning, CondDeletionBlocked, blocked.Message)
		}
	}
	err := r.writeStatus(ctx, obj, func(status map[string]any) {
		status["deletion"] = state.doc()
		if o != nil {
			ready, joining, failed, _ := o.counts()
			status["replicas"], status["joining"], status["failed"] = ready, joining, failed
			status["nodes"] = nodeRecords(o, nil, nil, now)
			if d := pendingDocs(pend); d != nil {
				status["pendingRequests"] = d
			} else {
				delete(status, "pendingRequests")
			}
		}
		delete(status, "removal")
		delete(status, "rollout")
		setCondition(status, blocked, now)
	})
	if errors.Is(err, controller.ErrNotFound) {
		return 0, nil
	}
	return r.cfg.JoinCheck, err
}

// release removes the finalizer: the object goes.
func (r *Reconciler) release(ctx context.Context, obj *api.CustomObject) error {
	if err := r.leading(ctx); err != nil {
		return err
	}
	_, err := r.Objects.UpdateObjectFinalizers(ctx, NodeGroupKind, obj.Namespace, obj.Name, nil, []string{Finalizer}, 0)
	if errors.Is(err, controller.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("removing the finalizer of node group %s: %w", obj.Name, err)
	}
	return nil
}

// deletionFailed reports a step of a deletion that failed, as downFailed does
// for a scale down.
func (r *Reconciler) deletionFailed(ctx context.Context, obj *api.CustomObject, what, target string, err error) {
	r.log.Warn(what, "group", obj.Name, "target", target, "error", err)
	r.event(ctx, obj, api.ObjectEventTypeWarning, "DeletionFailed", fmt.Sprintf("%s (%s): %v", what, target, err))
}

// uniq drops repeated entries, keeping the order.
func uniq(list []string) []string {
	seen := map[string]bool{}
	out := list[:0]
	for _, s := range list {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
