// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path"
	"slices"
	"sync"
	"time"

	"github.com/bacanoo-io/norca/norca/api"
)

// Node is a node of the cluster as the operator sees it.
type Node struct {
	ID   string
	Name string

	// Instance is the name of the instance the node runs on (the meta key
	// norca.instance), and Group its node group (norca.node_group); both
	// empty for a node the operator did not create.
	Instance string
	Group    string

	// Ready is a ready node, Eligible one that takes new work.
	Ready    bool
	Eligible bool

	// Starting is a node that has registered and is not ready yet.
	Starting bool

	// DownSince is since when the node has been down; zero for a node that
	// is not down.
	DownSince time.Time

	// CreateIndex tells which of two nodes registered first.
	CreateIndex uint64
}

// NodeLister lists the nodes of a datacenter, pool and class, and does what
// a scale down does to a node.
type NodeLister interface {
	Nodes(ctx context.Context, datacenter, pool, class string) ([]Node, error)
	SetIneligible(ctx context.Context, nodeID string) error

	// Detail reads what a scale down needs to know of a node; a node that
	// does not exist is ErrNodeNotFound.
	Detail(ctx context.Context, nodeID string) (*NodeDetail, error)
	// Drain starts a drain with the deadline (the node becomes ineligible);
	// CancelDrain stops one and makes the node eligible again; StopDrain
	// stops one and leaves the node ineligible.
	Drain(ctx context.Context, nodeID string, deadline time.Duration) error
	CancelDrain(ctx context.Context, nodeID string) error
	StopDrain(ctx context.Context, nodeID string) error
	SetEligible(ctx context.Context, nodeID string) error
	// Purge removes a node that is down from the cluster.
	Purge(ctx context.Context, nodeID string) error
	// Replaceable reports whether the allocation could be placed again
	// without the node: an allocation under distinct_hosts needs another
	// node that holds none of its job (or group). The reason says why not.
	Replaceable(ctx context.Context, alloc NodeAlloc, nodeID string) (bool, string, error)
	// Unplaced returns those of the allocations a drain stopped that their job
	// still needs and that no other allocation has replaced. before is what was kept
	// of the work before the drain.
	Unplaced(ctx context.Context, stopped []NodeAlloc, before []GroupBefore) ([]NodeAlloc, error)
	// Before returns what is kept of the work of a node before its drain.
	Before(ctx context.Context, work []NodeAlloc) ([]GroupBefore, error)
	// DrainPlan asks the servers which allocations of the node would have no
	// other place after a drain. ErrNoDrainPlan when they do not know the question.
	DrainPlan(ctx context.Context, nodeID string) (*DrainPlan, error)

	// SetMeta changes the dynamic meta of a node: a nil value removes a key.
	SetMeta(ctx context.Context, nodeID string, meta map[string]*string) error
	// AllocServices returns the names of the services an allocation
	// registers (of its group and of its tasks) and the time it keeps
	// running after their deregistration: the larger of the shutdown_delay
	// of its group and of its tasks.
	AllocServices(ctx context.Context, alloc NodeAlloc) ([]string, time.Duration, error)
}

// fencedNodes makes the writes of a NodeLister only while the fence lets
// them (Config.Leading; review finding CON-6b): a drain, an eligibility
// change, a purge or a meta change of an operator that no longer leads could
// undo what the leader does. A write method added to NodeLister needs its
// fence here too.
type fencedNodes struct {
	NodeLister
	leading func(ctx context.Context) error
}

func (f fencedNodes) SetIneligible(ctx context.Context, nodeID string) error {
	if err := f.leading(ctx); err != nil {
		return err
	}
	return f.NodeLister.SetIneligible(ctx, nodeID)
}

func (f fencedNodes) Drain(ctx context.Context, nodeID string, deadline time.Duration) error {
	if err := f.leading(ctx); err != nil {
		return err
	}
	return f.NodeLister.Drain(ctx, nodeID, deadline)
}

func (f fencedNodes) CancelDrain(ctx context.Context, nodeID string) error {
	if err := f.leading(ctx); err != nil {
		return err
	}
	return f.NodeLister.CancelDrain(ctx, nodeID)
}

func (f fencedNodes) StopDrain(ctx context.Context, nodeID string) error {
	if err := f.leading(ctx); err != nil {
		return err
	}
	return f.NodeLister.StopDrain(ctx, nodeID)
}

func (f fencedNodes) SetEligible(ctx context.Context, nodeID string) error {
	if err := f.leading(ctx); err != nil {
		return err
	}
	return f.NodeLister.SetEligible(ctx, nodeID)
}

func (f fencedNodes) Purge(ctx context.Context, nodeID string) error {
	if err := f.leading(ctx); err != nil {
		return err
	}
	return f.NodeLister.Purge(ctx, nodeID)
}

func (f fencedNodes) SetMeta(ctx context.Context, nodeID string, meta map[string]*string) error {
	if err := f.leading(ctx); err != nil {
		return err
	}
	return f.NodeLister.SetMeta(ctx, nodeID, meta)
}

// ErrNodeNotFound is returned for a node that does not exist.
var ErrNodeNotFound = errors.New("node not found")

// NodeDetail is what a scale down reads of a node.
type NodeDetail struct {
	Meta     map[string]string
	Ready    bool
	Eligible bool
	// Draining is a drain in progress; LastDrain is the status of the last
	// one (draining, complete, canceled), empty when there was none.
	Draining  bool
	LastDrain string
	// Allocs are the allocations that have not finished, those of system
	// jobs left out: they run on every node and do not make it busy.
	Allocs []NodeAlloc
	// Rest are the other allocations that still run there and end before the node goes:
	// those of sysbatch jobs, and those of any job that were told to stop and have not
	// stopped yet. They need no other place, but the end of the node cuts them off. A
	// system allocation that nobody told to stop runs as long as its node and is left out.
	Rest []NodeAlloc
	// Stopped are the allocations that the last drain stopped, those of system
	// jobs left out, and DrainEnded is when it was complete, else zero. The
	// scheduler stops the work of a drained node also when it has no other place
	// for it (Unplaced).
	Stopped []NodeAlloc
	// DrainStarted is when the last drain began.
	DrainStarted, DrainEnded time.Time
}

// isEmpty reports a node on which nothing runs any more that ends before the node goes.
func (d *NodeDetail) isEmpty() bool { return len(d.Allocs)+len(d.Rest) == 0 }

// isBusy reports a node with allocations that nobody told to stop and that end before the
// node goes.
func (d *NodeDetail) isBusy() bool {
	return len(d.Allocs) > 0 || slices.ContainsFunc(d.Rest, func(a NodeAlloc) bool { return a.IsUntold })
}

// isEnding reports a node on which allocations are still to stop, since the start of its
// drain or since they were told to. The drain is complete when the last ones, those of the
// system jobs, were told to: they may still write their logs or hold a volume. A node that
// does not answer never says that they stopped, so they have the time of a whole drain and
// no more.
func (d *NodeDetail) isEnding(spec *groupSpec, since, now time.Time) bool {
	return len(d.Rest) > 0 && now.Before(since.Add(spec.drainDeadline()+drainGrace))
}

// toldAfter is when the last allocation of Rest was told to stop, or since when that was
// before it.
func (d *NodeDetail) toldAfter(since time.Time) time.Time {
	for _, a := range d.Rest {
		if a.Told.After(since) {
			since = a.Told
		}
	}
	return since
}

// NodeAlloc is an allocation on a node.
type NodeAlloc struct {
	ID, Namespace, JobID, Group string
	// Name is the name within the job, which its replacement has too, and
	// CreateIndex tells which of the two is newer.
	Name        string
	CreateIndex uint64
	// Quota is the full quota for which it waits after a drain, "" for another reason.
	Quota string
	// Of an allocation of Rest: IsUntold says that nobody told it to stop, and Told is the
	// last change of one that was told to, by the servers or its client.
	IsUntold bool
	Told     time.Time
}

// APINodes lists the nodes with the Norca API. The node list has no meta, so
// a node is read once for its marks, which do not change; they are cached by
// node.
type APINodes struct {
	Client *api.Client

	mu    sync.Mutex
	marks map[string][2]string // instance and node group, by node ID
}

// Nodes implements NodeLister.
func (n *APINodes) Nodes(ctx context.Context, datacenter, pool, class string) ([]Node, error) {
	q := (&api.QueryOptions{}).WithContext(ctx)
	stubs, _, err := n.Client.Nodes().List(q)
	if err != nil {
		return nil, err
	}
	var out []Node
	for _, s := range stubs {
		if s.Datacenter != datacenter || s.NodePool != pool || (class != "" && s.NodeClass != class) {
			continue
		}
		marks, err := n.marksOf(ctx, s.ID)
		if err != nil {
			return nil, err
		}
		node := Node{
			ID: s.ID, Name: s.Name, Instance: marks[0], Group: marks[1],
			Ready:       s.Status == api.NodeStatusReady,
			Starting:    s.Status == api.NodeStatusInit,
			Eligible:    s.SchedulingEligibility == api.NodeSchedulingEligible,
			CreateIndex: s.CreateIndex,
		}
		// The list does not say since when a node has its status; the few
		// that are down are read for it.
		if s.Status == api.NodeStatusDown {
			info, _, err := n.Client.Nodes().Info(s.ID, q)
			if err != nil {
				return nil, err
			}
			node.DownSince = time.Unix(info.StatusUpdatedAt, 0)
		}
		out = append(out, node)
	}
	return out, nil
}

// SetIneligible implements NodeLister.
func (n *APINodes) SetIneligible(ctx context.Context, nodeID string) error {
	_, err := n.Client.Nodes().ToggleEligibility(nodeID, false, (&api.WriteOptions{}).WithContext(ctx))
	return err
}

// drainMeta marks the drains the operator starts.
var drainMeta = map[string]string{"norca.nodescaler": "scale-down"}

// Detail implements NodeLister.
func (n *APINodes) Detail(ctx context.Context, nodeID string) (*NodeDetail, error) {
	q := (&api.QueryOptions{}).WithContext(ctx)
	node, _, err := n.Client.Nodes().Info(nodeID, q)
	if err != nil {
		if isNotFound(err) {
			return nil, ErrNodeNotFound
		}
		return nil, err
	}
	d := &NodeDetail{
		Meta:     node.Meta,
		Ready:    node.Status == api.NodeStatusReady,
		Eligible: node.SchedulingEligibility == api.NodeSchedulingEligible,
		Draining: node.DrainStrategy != nil,
	}
	if node.LastDrain != nil {
		d.LastDrain, d.DrainStarted = string(node.LastDrain.Status), node.LastDrain.StartedAt
		if node.LastDrain.Status == api.DrainStatusComplete {
			d.DrainEnded = node.LastDrain.UpdatedAt
		}
	}
	allocs, _, err := n.Client.Nodes().Allocations(nodeID, q)
	if err != nil {
		return nil, err
	}
	for _, a := range allocs {
		jobType := ""
		if a.Job != nil && a.Job.Type != nil {
			jobType = *a.Job.Type
		}
		isAgent := jobType == api.JobTypeSystem || jobType == api.JobTypeSysbatch
		isRunning := a.ClientStatus == api.AllocClientStatusPending || a.ClientStatus == api.AllocClientStatusRunning
		isToStop := a.DesiredStatus != api.AllocDesiredStatusRun || a.DesiredTransition.ShouldMigrate()
		na := NodeAlloc{ID: a.ID, Namespace: a.Namespace, JobID: a.JobID, Group: a.TaskGroup, Name: a.Name, CreateIndex: a.CreateIndex}
		switch {
		case !isAgent && isWorking(a.DesiredStatus, a.ClientStatus):
			d.Allocs = append(d.Allocs, na)
		case isRunning && (isToStop || jobType == api.JobTypeSysbatch):
			if na.IsUntold = !isToStop; isToStop {
				na.Told = time.Unix(0, a.ModifyTime)
			}
			d.Rest = append(d.Rest, na)
		}
		if !isAgent && a.DesiredStatus == api.AllocDesiredStatusStop && a.DesiredTransition.ShouldMigrate() &&
			a.NextAllocation == "" && !d.DrainStarted.IsZero() && !time.Unix(0, a.ModifyTime).Before(d.DrainStarted) {
			d.Stopped = append(d.Stopped, na)
		}
	}
	return d, nil
}

// isWorking reports an allocation that runs or starts and is not told to stop.
func isWorking(desired, client string) bool {
	return desired == api.AllocDesiredStatusRun && (client == api.AllocClientStatusPending || client == api.AllocClientStatusRunning)
}

// Drain implements NodeLister.
func (n *APINodes) Drain(ctx context.Context, nodeID string, deadline time.Duration) error {
	_, err := n.Client.Nodes().UpdateDrainOpts(nodeID, &api.DrainOptions{
		DrainSpec: &api.DrainSpec{Deadline: deadline},
		Meta:      drainMeta,
	}, (&api.WriteOptions{}).WithContext(ctx))
	return err
}

// CancelDrain implements NodeLister.
func (n *APINodes) CancelDrain(ctx context.Context, nodeID string) error {
	_, err := n.Client.Nodes().UpdateDrainOpts(nodeID, &api.DrainOptions{MarkEligible: true, Meta: drainMeta},
		(&api.WriteOptions{}).WithContext(ctx))
	return err
}

// StopDrain implements NodeLister.
func (n *APINodes) StopDrain(ctx context.Context, nodeID string) error {
	_, err := n.Client.Nodes().UpdateDrainOpts(nodeID, &api.DrainOptions{MarkEligible: false, Meta: drainMeta},
		(&api.WriteOptions{}).WithContext(ctx))
	return err
}

// SetEligible implements NodeLister.
func (n *APINodes) SetEligible(ctx context.Context, nodeID string) error {
	_, err := n.Client.Nodes().ToggleEligibility(nodeID, true, (&api.WriteOptions{}).WithContext(ctx))
	return err
}

// SetMeta implements NodeLister.
func (n *APINodes) SetMeta(ctx context.Context, nodeID string, meta map[string]*string) error {
	_, err := n.Client.Nodes().Meta().Apply(&api.NodeMetaApplyRequest{NodeID: nodeID, Meta: meta},
		(&api.QueryOptions{}).WithContext(ctx))
	return err
}

// AllocServices implements NodeLister.
func (n *APINodes) AllocServices(ctx context.Context, a NodeAlloc) ([]string, time.Duration, error) {
	alloc, _, err := n.Client.Allocations().Info(a.ID, (&api.QueryOptions{Namespace: a.Namespace}).WithContext(ctx))
	if err != nil {
		return nil, 0, err
	}
	if alloc.Job == nil {
		return nil, 0, nil
	}
	var names []string
	var delay time.Duration
	for _, tg := range alloc.Job.TaskGroups {
		if tg == nil || tg.Name == nil || *tg.Name != alloc.TaskGroup {
			continue
		}
		if tg.ShutdownDelay != nil {
			delay = max(delay, *tg.ShutdownDelay)
		}
		for _, s := range tg.Services {
			if s != nil && s.Name != "" {
				names = append(names, s.Name)
			}
		}
		for _, t := range tg.Tasks {
			if t == nil {
				continue
			}
			delay = max(delay, t.ShutdownDelay)
			for _, s := range t.Services {
				if s != nil && s.Name != "" {
					names = append(names, s.Name)
				}
			}
		}
	}
	return names, delay, nil
}

// Purge implements NodeLister.
func (n *APINodes) Purge(ctx context.Context, nodeID string) error {
	_, _, err := n.Client.Nodes().Purge(nodeID, (&api.QueryOptions{}).WithContext(ctx))
	if err != nil && isNotFound(err) {
		return nil
	}
	n.mu.Lock()
	delete(n.marks, nodeID)
	n.mu.Unlock()
	return err
}

// Replaceable implements NodeLister. Only distinct_hosts is checked: the
// allocation needs a node of the job's datacenters and node pool that is
// ready, eligible, not the node that goes, and holds no allocation of the job
// (a constraint of the job) or of its group (a constraint of the group).
// Other constraints of the job are not looked at.
func (n *APINodes) Replaceable(ctx context.Context, alloc NodeAlloc, nodeID string) (bool, string, error) {
	q := (&api.QueryOptions{Namespace: alloc.Namespace}).WithContext(ctx)
	job, _, err := n.Client.Jobs().Info(alloc.JobID, q)
	if err != nil {
		if isNotFound(err) {
			return true, "", nil
		}
		return false, "", err
	}
	byJob := hasDistinctHosts(job.Constraints)
	byGroup := false
	for _, tg := range job.TaskGroups {
		if tg.Name != nil && *tg.Name == alloc.Group {
			byGroup = hasDistinctHosts(tg.Constraints)
		}
	}
	if !byJob && !byGroup {
		return true, "", nil
	}

	allocs, _, err := n.Client.Jobs().Allocations(alloc.JobID, false, q)
	if err != nil {
		return false, "", err
	}
	holding := map[string]bool{}
	for _, a := range allocs {
		if !isWorking(a.DesiredStatus, a.ClientStatus) {
			continue
		}
		if byJob || a.TaskGroup == alloc.Group {
			holding[a.NodeID] = true
		}
	}
	pool := "default"
	if job.NodePool != nil && *job.NodePool != "" {
		pool = *job.NodePool
	}
	stubs, _, err := n.Client.Nodes().List((&api.QueryOptions{}).WithContext(ctx))
	if err != nil {
		return false, "", err
	}
	for _, s := range stubs {
		if s.ID == nodeID || holding[s.ID] || s.Status != api.NodeStatusReady || s.SchedulingEligibility != api.NodeSchedulingEligible {
			continue
		}
		if pool != "all" && s.NodePool != pool {
			continue
		}
		for _, dc := range job.Datacenters {
			if ok, _ := path.Match(dc, s.Datacenter); ok {
				return true, "", nil
			}
		}
	}
	return false, fmt.Sprintf("allocation %s of job %s needs a node of its own (distinct_hosts) and no other node is free for it",
		alloc.ID, alloc.JobID), nil
}

// Unplaced implements NodeLister. An allocation is replaced by a newer one of
// its name, also when that has ended, and it is not needed any more when its job
// or group is gone or stopped, or runs its count without it. A batch job does not run
// its count for ever: what the drain ended counts as done or is placed again, and only
// in the second case an evaluation of its group is left. A free name of the group may
// have got the place (drain_before.go).
func (n *APINodes) Unplaced(ctx context.Context, stopped []NodeAlloc, before []GroupBefore) ([]NodeAlloc, error) {
	type jobKey struct{ namespace, id string }
	byJob := map[jobKey][]NodeAlloc{}
	var keys []jobKey
	for _, a := range stopped {
		k := jobKey{a.Namespace, a.JobID}
		if byJob[k] == nil {
			keys = append(keys, k)
		}
		byJob[k] = append(byJob[k], a)
	}
	var unplaced []NodeAlloc
	for _, k := range keys {
		q := (&api.QueryOptions{Namespace: k.namespace}).WithContext(ctx)
		job, _, err := n.Client.Jobs().Info(k.id, q)
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if job.Stop != nil && *job.Stop {
			continue
		}
		allocs, _, err := n.Client.Jobs().Allocations(k.id, false, q)
		if err != nil {
			return nil, err
		}
		isBatch := job.Type != nil && *job.Type == api.JobTypeBatch
		byGroup := map[string][]NodeAlloc{}
		for _, a := range byJob[k] {
			byGroup[a.Group] = append(byGroup[a.Group], a)
		}
		var lost []NodeAlloc
		for _, name := range slices.Sorted(maps.Keys(byGroup)) {
			list := byGroup[name]
			lost = append(lost, lostWork(list, findBefore(before, list[0]), countOf(job, name), isBatch, allocs)...)
		}
		if len(lost) == 0 {
			continue
		}
		evals, _, err := n.Client.Jobs().Evaluations(k.id, q)
		if err != nil {
			return nil, err
		}
		for _, a := range lost {
			if isBatch && !isToPlace(evals, a.Group) {
				continue
			}
			a.Quota = fullQuota(evals, a.Group)
			unplaced = append(unplaced, a)
		}
	}
	return unplaced, nil
}

// fullQuota names the quota for which work of the group waits, "" when it waits for
// something else.
func fullQuota(evals []*api.Evaluation, group string) string {
	for _, e := range evals {
		if e.Status == api.EvalStatusBlocked && e.FailedTGAllocs[group] != nil && e.QuotaLimitReached != "" {
			return e.QuotaLimitReached
		}
	}
	return ""
}

// isToPlace reports whether the servers still want to place work of the group: with an
// evaluation to come, or one that waits because the group found no node.
func isToPlace(evals []*api.Evaluation, group string) bool {
	return slices.ContainsFunc(evals, func(e *api.Evaluation) bool {
		return e.Status == api.EvalStatusPending || e.Status == api.EvalStatusBlocked && e.FailedTGAllocs[group] != nil
	})
}

// hasDistinctHosts reports whether the constraints ask for distinct hosts.
func hasDistinctHosts(cs []*api.Constraint) bool {
	for _, c := range cs {
		if c != nil && c.Operand == api.ConstraintDistinctHosts && (c.RTarget == "" || c.RTarget == "true") {
			return true
		}
	}
	return false
}

// isStatus reports an API error with the HTTP status code.
func isStatus(err error, code int) bool {
	ue, ok := errors.AsType[api.UnexpectedResponseError](err)
	return ok && ue.StatusCode() == code
}

// isNotFound reports a 404 of the API.
func isNotFound(err error) bool {
	if ue, ok := errors.AsType[api.UnexpectedResponseError](err); ok {
		return ue.StatusCode() == http.StatusNotFound
	}
	return false
}

func (n *APINodes) marksOf(ctx context.Context, nodeID string) ([2]string, error) {
	n.mu.Lock()
	m, ok := n.marks[nodeID]
	n.mu.Unlock()
	if ok {
		return m, nil
	}
	node, _, err := n.Client.Nodes().Info(nodeID, (&api.QueryOptions{}).WithContext(ctx))
	if err != nil {
		return [2]string{}, err
	}
	m = [2]string{node.Meta[MetaInstance], node.Meta[MetaNodeGroup]}
	n.mu.Lock()
	if n.marks == nil {
		n.marks = map[string][2]string{}
	}
	n.marks[nodeID] = m
	n.mu.Unlock()
	return m, nil
}
