// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"fmt"
	"slices"
	"time"

	provider "github.com/bacanoo-io/norca-platform/provider/node"
	"github.com/bacanoo-io/norca/norca/api"
)

// The repair of nodes. A node can be down while its instance runs: the
// machine hangs, its agent died, its network is gone. Such a node is neither
// ready nor joining, so nothing replaces it: it holds a place under the
// maximum of the group for good, and the autoscaler never lowers a group
// whose scale differs from its ready nodes. After repair.after the instance
// is deleted; the group is then one short of its scale and asks for a new
// one, like after any instance that is gone.
//
// When half or more of the nodes of the group are down, at least two, it can be
// what they share that failed (the datacenter, the network to the servers), and
// new machines would fare no better. Then one node is replaced, and the next one
// only when the replacement is ready: so an outage costs one machine, and nodes
// that are really dead come back one after the other. When the replacement does
// not join or is down itself, the next one is made repair.retry_after later, or at once
// for a new template or rolling.generation. It takes the place of the one that failed,
// which is deleted then, so there is never more than one such machine. A node counts as
// down until its replacement is ready. spec.replicas stays as it is.
//
// While JoinFailing stops the group from asking for instances, the first replacement waits
// for the next try of the group (join.retry_after) and is that try.
//
// Until then a replacement that does not join is kept: what cut the others off can keep
// it away too, and it joins with them. It has join.deadline again when the others are
// back. It is no join failure, as it says nothing of the template. JoinFailing, which
// stops the group from asking for instances, does not stop the next replacement: when that
// one joins, JoinFailing ends.
//
// status.repair keeps the last replacement: the request before it, so that the
// instances of later requests are known as made since, the template, and since
// when it has failed. It is written before the instance is deleted.

const (
	// CondRepairHeld is True while nodes that are down wait for their repair
	// because too many of the group are down.
	CondRepairHeld = "RepairHeld"

	// The reasons of RepairHeld: the nodes are replaced one after the other, none
	// can be replaced, and the last replacement was no help.
	reasonTooManyDown       = "TooManyDown"
	reasonNotReplaced       = "NotReplaced"
	reasonReplacementFailed = "ReplacementFailed"

	// defaultRepairAfter is how long a node is down before its instance is
	// replaced: longer than a reboot and than the deadline of a join.
	defaultRepairAfter = 15 * time.Minute
	// defaultRetryAfter is the time from a replacement that failed to the next one, and from
	// a node that did not join to the next try of a group that stopped (join.go).
	defaultRetryAfter = time.Hour
)

// repairEnabled reports whether the instances of nodes that are down are
// replaced (repair.enabled, true by default).
func (s *groupSpec) repairEnabled() bool {
	return s.Repair.Enabled == nil || *s.Repair.Enabled
}

// repairAfter is how long a node must be down before its instance is
// replaced (repair.after, 15 minutes by default).
func (s *groupSpec) repairAfter() time.Duration {
	return durationOr(s.Repair.After, defaultRepairAfter)
}

// retryAfter is the time from a replacement that failed to the next one
// (repair.retry_after, 1 hour by default).
func (s *groupSpec) retryAfter() time.Duration {
	return durationOr(s.Repair.RetryAfter, defaultRetryAfter)
}

// lastRepair is status.repair: the last replacement made while too many nodes were
// down.
type lastRepair struct {
	Request  int64     // the number of the last request before it
	Revision string    // the template and the generation (repairRevision)
	Failed   time.Time // since when it has failed, zero when it has not
}

// repairRevision is what a failed replacement says something of: the template, and
// rolling.generation, which is raised for an image that was mended under its name.
func (s *groupSpec) repairRevision() string {
	return fmt.Sprintf("%s/%d", s.templateRevision(), s.Rolling.Generation)
}

// isRetryDue reports whether the next replacement is made for the one that failed.
func (l *lastRepair) isRetryDue(spec *groupSpec, now time.Time) bool {
	return l.Revision != spec.repairRevision() || now.Sub(l.Failed) >= spec.retryAfter()
}

func readLastRepair(status map[string]any) *lastRepair {
	d, ok := status["repair"].(map[string]any)
	if !ok {
		return nil
	}
	request, _ := d["request"].(float64)
	revision, _ := d["revision"].(string)
	failed, _ := d["failed"].(string)
	last := &lastRepair{Request: int64(request), Revision: revision}
	last.Failed, _ = time.Parse(time.RFC3339, failed)
	return last
}

// put sets the last replacement in the status, nil for none.
func (l *lastRepair) put(status map[string]any) {
	if l == nil {
		delete(status, "repair")
		return
	}
	doc := map[string]any{"request": l.Request, "revision": l.Revision}
	if !l.Failed.IsZero() {
		doc["failed"] = l.Failed.UTC().Format(time.RFC3339)
	}
	status["repair"] = doc
}

// repairState says what became of the last replacement.
type repairState int

const (
	replacementNone   repairState = iota // there is none, or it is ready
	replacementComing                    // it is asked for, or joining
	replacementDown                      // its node is down or did not join in time
	replacementGone                      // it was made and failed or did not join
)

// replacementOf looks for the instances made since the last replacement. missing says
// whether the group has fewer than its scale, and last is the number of the last
// request.
func (r *Reconciler) replacementOf(l *lastRepair, group string, o *observed, isLate func(provider.Instance) bool,
	pend []*pendingRequest, missing bool, last int64) repairState {
	if l == nil {
		return replacementNone
	}
	state := replacementNone
	for _, inst := range o.instances {
		if n, ok := r.requestNumber(group, inst.RequestID); !ok || n <= l.Request || !isLive(inst) {
			continue
		}
		switch node, ok := o.nodeOf[instanceKey(inst)]; {
		case ok && node.Ready:
			return replacementNone
		case ok && !node.DownSince.IsZero(), !ok && isLate(inst):
			if state == replacementNone {
				state = replacementDown
			}
		default:
			state = replacementComing
		}
	}
	isAwaited := slices.ContainsFunc(pend, func(p *pendingRequest) bool { return p.Number > l.Request })
	switch {
	case state != replacementNone:
		return state
	case isAwaited, missing && last == l.Request:
		return replacementComing
	case last > l.Request:
		return replacementGone
	}
	return replacementNone // the instance was not deleted
}

// awaitedReplacement returns whether an instance of the request ID is a replacement that
// is not deleted for its join: the repair is held, or was until less than join.deadline ago.
func (r *Reconciler) awaitedReplacement(group string, status map[string]any, spec *groupSpec, now time.Time) func(id string) bool {
	last := readLastRepair(status)
	since, _ := time.Parse(time.RFC3339, conditionField(status, CondRepairHeld, "lastTransitionTime"))
	isAwaited := last != nil &&
		(conditionStatusOf(status, CondRepairHeld) == "True" || now.Sub(since) < spec.joinDeadline())
	return func(id string) bool {
		n, ok := r.requestNumber(group, id)
		return isAwaited && ok && n > last.Request
	}
}

// repairResult is what the repair of a look leaves.
type repairResult struct {
	cond condition
	last *lastRepair // status.repair
	// open is how many instances of the scale are not asked for: the place of a
	// replacement that failed.
	open int64
	// tries is 1 when a replacement is still to be asked for, also while JoinFailing.
	tries int64
	// next is the time until the next replacement, 0 for none.
	next time.Duration
}

// repairDown deletes the instances whose node has been down for repair.after,
// one at a time when too many nodes of the group are down. The nodes of the
// deleted instances are added to the join state to be purged; the instances leave o.
func (r *Reconciler) repairDown(ctx context.Context, obj *api.CustomObject, client *provider.Client, group string,
	spec *groupSpec, o *observed, js *joinState, pend []*pendingRequest, isDecided bool, now time.Time) repairResult {

	notHeld := repairResult{cond: condition{Type: CondRepairHeld, Status: "False", Reason: "NotHeld"}}
	if !spec.repairEnabled() {
		return notHeld
	}

	after := spec.repairAfter()
	withNode, down := 0, 0
	var due []provider.Instance
	for _, inst := range o.instances {
		node, ok := o.nodeOf[instanceKey(inst)]
		if !isLive(inst) || !ok || o.retiring[inst.ID] {
			continue
		}
		withNode++
		if node.DownSince.IsZero() {
			continue
		}
		down++
		if now.Sub(node.DownSince) >= after {
			due = append(due, inst)
		}
	}

	last := readLastRepair(normalize(obj.Status))
	request := r.nextRequest(obj, o.instances) - 1
	_, _, _, live := o.counts()
	missing := spec.replicas() - live
	isLate := func(inst provider.Instance) bool {
		return !inst.CreatedAt.IsZero() && now.Sub(inst.CreatedAt) > spec.joinDeadline()
	}
	state := r.replacementOf(last, obj.Name, o, isLate, pend, missing > 0, request)
	switch {
	case state == replacementNone:
		last = nil
	case state == replacementComing:
		last.Failed = time.Time{}
	case last.Failed.IsZero(), last.Failed.After(now): // written with a clock that was ahead
		last.Failed = now
	}
	isReplacement := func(inst provider.Instance) bool {
		n, ok := r.requestNumber(obj.Name, inst.RequestID)
		return last != nil && ok && n > last.Request && isLive(inst)
	}
	// The replacement counts as down also without a node.
	hasNoNode := slices.ContainsFunc(o.instances, func(inst provider.Instance) bool {
		_, ok := o.nodeOf[instanceKey(inst)]
		return !ok && isReplacement(inst)
	})
	if state == replacementComing || state == replacementDown && hasNoNode || state == replacementGone && missing > 0 {
		withNode++
		down++
	}
	if down < 2 || down*2 < withNode {
		for _, inst := range due {
			r.replaceDown(ctx, obj, client, group, o, js, inst, now)
		}
		if hasNoNode {
			notHeld.last = last // it may still join
		}
		return notHeld
	}

	res := repairResult{last: last, cond: condition{Type: CondRepairHeld, Status: "True", Reason: reasonTooManyDown}}
	what := fmt.Sprintf("%d of the %d nodes of the group are down", down, withNode)
	switch {
	case state != replacementNone && state != replacementComing:
		if isDecided && last.isRetryDue(spec, now) &&
			r.retryRepair(ctx, obj, client, group, spec, o, js, state, isReplacement, isLate, request, now) {
			res.last = &lastRepair{Request: request, Revision: spec.repairRevision()}
			res.tries = 1
			res.cond.Message = what + ": the last replacement failed, and another one takes its place"
			return res
		}
		if state == replacementGone {
			res.open = min(missing, 1)
		}
		res.cond.Reason = reasonReplacementFailed
		res.cond.Message = what + ", and the replacement of one of them did not join or is down too: no other one is made " +
			"until fewer than half are down, the template or rolling.generation changes, or " +
			last.Failed.Add(spec.retryAfter()).UTC().Format(time.RFC3339) + " (repair.retry_after)"
		res.next = max(last.Failed.Add(spec.retryAfter()).Sub(now), r.cfg.RetryAfter)
		return res
	case state == replacementComing:
		isMade := slices.ContainsFunc(o.instances, isReplacement) || slices.ContainsFunc(pend, func(p *pendingRequest) bool {
			return p.Number > last.Request && !p.overdue(now, r.cfg.ListGrace)
		})
		if !isMade {
			res.tries = 1
		}
		res.cond.Message = what + ": they are replaced one at a time, the next one when the last replacement is ready"
		return res
	case len(due) == 0:
		return notHeld
	case !isDecided || js.isStopped(spec) && !js.isRetryDue(spec, o, now):
		res.cond.Reason = reasonNotReplaced
		res.cond.Message = what + ": they are not repaired while no instance is asked for"
		return res
	}

	res.cond.Reason = reasonNotReplaced
	res.cond.Message = what + ": none of those that are down for long enough can be replaced"
	res.last = &lastRepair{Request: request, Revision: spec.repairRevision()}
	if err := r.writeStatus(ctx, obj, res.last.put); err != nil {
		r.log.Warn("no node that is down is replaced: the status cannot be written", "group", obj.Name, "error", err)
		res.last = last
		return res
	}
	slices.SortStableFunc(due, func(a, b provider.Instance) int {
		return o.nodeOf[instanceKey(a)].DownSince.Compare(o.nodeOf[instanceKey(b)].DownSince)
	})
	for _, inst := range due {
		if r.replaceDown(ctx, obj, client, group, o, js, inst, now) {
			res.cond.Reason = reasonTooManyDown
			res.cond.Message = what + ": they are replaced one at a time, the next one when the last replacement is ready"
			res.tries = 1
			return res
		}
	}
	res.last = nil
	return res
}

// retryRepair makes room for the next replacement: the one that failed is deleted, unless
// it is gone. It reports whether there is room.
func (r *Reconciler) retryRepair(ctx context.Context, obj *api.CustomObject, client *provider.Client, group string,
	spec *groupSpec, o *observed, js *joinState, state repairState, isReplacement, isLate func(provider.Instance) bool,
	request int64, now time.Time) bool {

	write := func() bool {
		next := &lastRepair{Request: request, Revision: spec.repairRevision()}
		err := r.writeStatus(ctx, obj, next.put)
		if err != nil {
			r.log.Warn("the replacement that failed is not replaced: the status cannot be written", "group", obj.Name, "error", err)
		}
		return err == nil
	}
	if state == replacementGone {
		return write()
	}
	i := slices.IndexFunc(o.instances, func(inst provider.Instance) bool {
		node, hasNode := o.nodeOf[instanceKey(inst)]
		return isReplacement(inst) && (hasNode && !node.DownSince.IsZero() && !r.isProtected(ctx, node.ID) || !hasNode && isLate(inst))
	})
	if i < 0 || !write() {
		return false
	}
	inst := o.instances[i]
	if _, hasNode := o.nodeOf[instanceKey(inst)]; hasNode {
		return r.replaceDown(ctx, obj, client, group, o, js, inst, now)
	}
	if err := client.Delete(ctx, group, inst.ID); err != nil {
		r.log.Warn("deleting the replacement that failed did not work", "group", obj.Name, "instance", inst.ID, "error", err)
		return false
	}
	r.event(ctx, obj, api.ObjectEventTypeWarning, "ReplacementDeleted", fmt.Sprintf(
		"the node of instance %s, a replacement, did not join; the instance is deleted and another one takes its place", inst.ID))
	o.drop(inst.ID)
	return true
}

// replaceDown deletes the instance of a node that is down, unless the node is
// protected, and reports whether it did. The group is one short of its scale then.
func (r *Reconciler) replaceDown(ctx context.Context, obj *api.CustomObject, client *provider.Client, group string,
	o *observed, js *joinState, inst provider.Instance, now time.Time) bool {

	node := o.nodeOf[instanceKey(inst)]
	if r.isProtected(ctx, node.ID) {
		return false
	}
	if err := client.Delete(ctx, group, inst.ID); err != nil {
		// Kept, and repaired at a later look.
		r.log.Warn("deleting the instance of a node that is down failed",
			"group", obj.Name, "instance", inst.ID, "node", node.ID, "error", err)
		return false
	}
	js.Deleted = append(js.Deleted, deletedInstance{Instance: instanceKey(inst), Node: node.ID, At: now})
	r.event(ctx, obj, api.ObjectEventTypeWarning, "NodeRepaired", fmt.Sprintf(
		"node %s of instance %s has been down for %s; the instance is deleted and replaced",
		node.ID, inst.ID, now.Sub(node.DownSince).Round(time.Second)))
	o.drop(inst.ID)
	return true
}

// isProtected reports whether a node carries the mark that keeps the
// operator from replacing it. A node that cannot be read is not replaced.
func (r *Reconciler) isProtected(ctx context.Context, nodeID string) bool {
	d, err := r.Nodes.Detail(ctx, nodeID)
	if err != nil {
		return true
	}
	return d.Meta[MetaProtect] == "true"
}
