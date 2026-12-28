// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

// Package operator is the node scaling operator (norca-nodescaler): it makes
// the machines of a NodeGroup match its scale. The core decides the scale
// (spec.replicas, written by the built-in autoscaler, an external one or a
// person); the operator asks the group's provider for the instances that are
// missing, matches the nodes that join with their instances, and reports
// what there is in the status of the group: the ready nodes (replicas), the
// instances whose node has not joined (joining), the failed ones, the size of
// a machine (capacity, allocatable), the instances (nodes) and the
// conditions ProviderAvailable and Provisioned.
//
// A request to the provider is idempotent by its ID (region/group/number):
// a request repeated after a failure or a restart creates nothing more, and
// the instances of a request that the provider does not list yet count as
// live for a grace time (pending.go). The join of the nodes is tracked
// (join.go), the instances of groups that are gone are swept (orphans.go),
// the instances above the scale are removed one at a time (scaledown.go), and
// a deleted group keeps its object until its instances are dealt with by
// spec.deletion (deletion.go).
package operator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bacanoo-io/norca-platform/nodescaler/bootstrap"
	provider "github.com/bacanoo-io/norca-platform/provider/node"
	"github.com/bacanoo-io/norca/norca/api"
	"github.com/bacanoo-io/norca/norca/controller"
)

// Config are the settings of the operator.
type Config struct {
	// Region is the region of the cluster: a label of the instances, the start
	// of their names (instanceName) and the first part of the request IDs.
	Region string

	// ProviderTTL is how old the heartbeat of a provider may be (default 3
	// minutes).
	ProviderTTL time.Duration

	// TokenNamespace is the namespace of the Variables with the tokens of the
	// providers (default "norca-system").
	TokenNamespace string

	// AllowHTTP accepts http endpoints of providers (development only).
	AllowHTTP bool

	// HTTP is the client of the calls to the providers; nil uses one with a
	// 30 second timeout.
	HTTP *http.Client

	// RetryAfter is the wait after a failure of the provider (default 30
	// seconds); JoinCheck the wait while instances join (default 15
	// seconds).
	RetryAfter time.Duration
	JoinCheck  time.Duration

	// OrphanAfter is the time after which an orphaned instance without a
	// node is deleted (default 15 minutes, the default join deadline), from when the
	// sweep saw it first.
	OrphanAfter time.Duration

	// ListGrace is how long the instances of a request count as live while
	// the listing of the provider does not show them (default 2 minutes);
	// after it the request is made again with the same ID (pending.go).
	ListGrace time.Duration

	// DeleteOrphans deletes orphaned instances that run a node too; without
	// it they are only reported (orphans.go).
	DeleteOrphans bool

	// Metrics receives the operator's own measurements, such as the orphans
	// a sweep found (controller.TextMetrics); nil drops them.
	Metrics OwnMetrics

	// Bootstrap gives the template of the bootstrap of a node; nil sends
	// no bootstrap, only the names of the instances.
	Bootstrap BootstrapSource

	// Network gives the cluster ranges of the region, which the network of
	// a group is checked against; nil leaves the check out.
	Network NetworkSource

	// Join makes the new nodes join with a key of their own (package join):
	// their bootstrap carries a one-time token and the join endpoints, no
	// key and no certificate. nil puts the key and the certificate into the
	// bootstrap. It needs Bootstrap.
	Join JoinIssuer

	// Leading is the fence of the side effects of a reconcile (review
	// finding CON-6b): it is called right before every call that creates or
	// deletes an instance, every write of a node (drain, eligibility, purge,
	// meta), status write and event, and the removal of the finalizer, and
	// an error it returns (wrapping controller.ErrNotLeader) stops the
	// write. Set it to controller.Controller.Leading of the controller that
	// runs the reconciler; nil writes always (no leader election).
	Leading func(ctx context.Context) error

	Logger *slog.Logger
	Now    func() time.Time
}

// OwnMetrics receives the measurements of the operator itself. The labels
// are name and value pairs.
type OwnMetrics interface {
	SetGauge(name string, v float64, labels ...string)
	AddCounter(name string, v float64, labels ...string)
}

// Reconciler reconciles NodeGroup objects.
type Reconciler struct {
	Objects controller.ObjectsAPI
	Nodes   NodeLister

	cfg       Config
	providers *providers
	seen      instancesSeen
	log       *slog.Logger
	now       func() time.Time
}

// NewReconciler returns the reconciler of node groups.
func NewReconciler(backend controller.Backend, nodes NodeLister, cfg Config) *Reconciler {
	if cfg.ProviderTTL <= 0 {
		cfg.ProviderTTL = 3 * time.Minute
	}
	if cfg.TokenNamespace == "" {
		cfg.TokenNamespace = "norca-system"
	}
	if cfg.RetryAfter <= 0 {
		cfg.RetryAfter = 30 * time.Second
	}
	if cfg.JoinCheck <= 0 {
		cfg.JoinCheck = 15 * time.Second
	}
	if cfg.OrphanAfter <= 0 {
		cfg.OrphanAfter = 15 * time.Minute
	}
	if cfg.ListGrace <= 0 {
		cfg.ListGrace = defaultListGrace
	}
	if cfg.HTTP == nil {
		cfg.HTTP = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	r := &Reconciler{
		Objects: backend,
		cfg:     cfg,
		log:     cfg.Logger,
		now:     cfg.Now,
	}
	// The fence is read at every call, so a test can set it later.
	r.Nodes = fencedNodes{NodeLister: nodes, leading: r.leading}
	r.providers = &providers{
		objs: backend, vars: backend, ttl: cfg.ProviderTTL, tokenNamespace: cfg.TokenNamespace,
		allowHTTP: cfg.AllowHTTP, http: cfg.HTTP, now: cfg.Now, cacheFor: 3 * time.Second,
		leading: r.leading,
	}
	return r
}

// leading is the fence of a side effect (Config.Leading): nil if the
// operator may make it.
func (r *Reconciler) leading(ctx context.Context) error {
	if r.cfg.Leading == nil {
		return nil
	}
	return r.cfg.Leading(ctx)
}

// observed is what the operator found for a group.
type observed struct {
	instances []provider.Instance // of this group
	capacity  *provider.Capacity
	nodeOf    map[string]Node // the joined node of an instance, by instanceKey
	slow      map[string]bool // instances still joining after join.slow_after
	// seen is when the operator saw an instance first, by its ID and the clock of the operator
	// (status.nodes), or the last answer that named it (status.pendingRequests). One that is
	// not in it is seen now for the first time.
	seen map[string]time.Time
	// retiring are the old instances of replacements that surge: they no
	// longer count in the scale (rollout.go).
	retiring map[string]bool
	// pending is how many instances the provider was asked for and answered
	// with that its listing does not show yet (pending.go): they count as
	// live and as joining, and are not in instances.
	pending int64
}

// observe takes the instances of the group from the provider's group.
// The status says since when it knows them.
func (r *Reconciler) observe(group string, pg *provider.Group, status map[string]any, now time.Time) *observed {
	o := &observed{capacity: pg.Capacity, nodeOf: map[string]Node{}, seen: map[string]time.Time{}}
	asked := map[string]time.Time{}
	for _, p := range readPending(status) {
		asked[r.requestID(group, p.Number)] = p.At
	}
	for _, inst := range pg.Instances {
		if inst.Labels[LabelNodeGroup] == group && (inst.Labels[LabelRegion] == "" || inst.Labels[LabelRegion] == r.cfg.Region) {
			o.instances = append(o.instances, inst)
			if at, ok := asked[inst.RequestID]; ok {
				o.seen[inst.ID] = at
			}
		}
	}
	list, _ := status["nodes"].([]any)
	for _, raw := range list {
		doc, _ := raw.(map[string]any)
		id, _ := doc["instance"].(string)
		at, _ := doc["seen"].(string)
		if seen, err := time.Parse(time.RFC3339, at); err == nil {
			o.seen[id] = seen
		}
	}
	// A time that is to come was written by an operator with another clock.
	maps.DeleteFunc(o.seen, func(_ string, at time.Time) bool { return at.After(now) })
	return o
}

// counts returns the ready nodes, the instances whose node has not joined
// (the slow ones left out: they no longer count as capacity) or still starts,
// the failed instances and the live instances (creating or running). The
// instances the listing of the provider does not show yet are live and joining.
func (o *observed) counts() (ready, joining, failed, live int64) {
	joining, live = o.pending, o.pending
	for _, inst := range o.instances {
		if o.retiring[inst.ID] {
			continue
		}
		switch inst.State {
		case provider.StateFailed:
			failed++
			continue
		case provider.StateCreating, provider.StateRunning:
			live++
		default:
			continue
		}
		switch n, ok := o.nodeOf[instanceKey(inst)]; {
		case ok && n.Ready:
			ready++
		case ok && n.Starting, !ok && !o.slow[inst.ID]:
			joining++
		}
	}
	return ready, joining, failed, live
}

// age is how long the operator knows the instance without a node: one that lost its node counts
// anew. The time that the provider made it at is
// by another clock, or not known.
func (o *observed) age(inst provider.Instance, now time.Time) time.Duration {
	if seen, ok := o.seen[inst.ID]; ok {
		return now.Sub(seen)
	}
	return 0
}

// isJoining reports whether an instance has no node yet, also a slow one.
func (o *observed) isJoining() bool {
	return o.pending > 0 || slices.ContainsFunc(o.instances, func(inst provider.Instance) bool {
		_, hasNode := o.nodeOf[instanceKey(inst)]
		return isLive(inst) && !hasNode
	})
}

// Reconcile implements controller.Reconciler.
func (r *Reconciler) Reconcile(ctx context.Context, key controller.ObjectKey) (time.Duration, error) {
	obj, err := r.Objects.ReadObject(ctx, NodeGroupKind, key.Namespace, key.Name)
	if errors.Is(err, controller.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if obj.DeletionTime != 0 {
		// The finalizer keeps the group until its instances are dealt with
		// by spec.deletion (deletion.go).
		return r.deleteGroup(ctx, obj)
	}
	spec, err := decodeSpec(obj.Spec)
	if err != nil {
		r.log.Warn("node group skipped", "group", obj.Name, "error", err)
		return 0, nil
	}
	if !spec.enabled() || spec.Provider == "" {
		// A disabled group, or one without a provider (an external engine
		// that brings its own machines), is left alone.
		return 0, nil
	}
	if !slices.Contains(obj.Finalizers, Finalizer) {
		// Before the first instance: a deletion of the group waits for the
		// operator from now on.
		// Without the capability (manage-finalizers) the group is still
		// scaled; a deletion then leaves its instances to the orphan sweep.
		withFinalizer, err := r.Objects.UpdateObjectFinalizers(ctx, NodeGroupKind, obj.Namespace, obj.Name, []string{Finalizer}, nil, 0)
		switch {
		case errors.Is(err, controller.ErrConflict) || errors.Is(err, controller.ErrNotFound):
			return 0, nil // deleted meanwhile: the deletion is reconciled next
		case err != nil:
			r.log.Warn("adding the finalizer failed; a deletion of the group will not wait for its instances",
				"group", obj.Name, "error", err)
		default:
			obj = withFinalizer
		}
	}
	group := spec.providerGroup()
	now := r.now()

	client, err := r.providers.client(ctx, spec.Provider, group)
	if un, ok := errors.AsType[*errUnavailable](err); ok {
		return r.unavailable(ctx, obj, un.reason, un.message)
	}
	if err != nil {
		return 0, err
	}
	pg, err := client.Group(ctx, group, spec.Node.Parameters)
	if errors.Is(err, provider.ErrUnknownGroup) {
		return r.unavailable(ctx, obj, "UnknownGroup", fmt.Sprintf("provider %q has no group %q", spec.Provider, group))
	}
	if err != nil {
		return r.unavailable(ctx, obj, "ProviderUnavailable", fmt.Sprintf("provider %q: %v", spec.Provider, err))
	}

	prevStatus := normalize(obj.Status)
	o := r.observe(obj.Name, pg, prevStatus, now)
	// The requests whose instances the listing has not all shown: within the
	// grace time those instances count as live.
	pend := r.pending(obj.Name, prevStatus, o.instances)
	o.pending = r.awaited(pend, now)
	// The names of their instances are names of instances of the group, as
	// those of the listing are: a machine can boot before the listing shows
	// it.
	awaitedNames := pendingNames(r.cfg.Region, obj.Name, pend)
	undecided := spec.undecided()
	if undecided {
		// Until the autoscaler sets the scale the group stays as it is: no
		// instance is asked for or removed.
		o.retiring = readRollout(prevStatus).retiring()
		_, _, _, live := o.counts()
		o.retiring = nil // roll says it again
		spec.Replicas = &live
	}
	if r.cfg.Join != nil {
		live := maps.Clone(awaitedNames)
		for _, inst := range o.instances {
			live[instanceKey(inst)] = true
		}
		kept, err := r.cfg.Join.Prune(ctx, obj.Name, instancePrefix(r.cfg.Region, obj.Name), live,
			r.joinedOfUnknownRequest(obj.Name, prevStatus, now, map[string]time.Time{}))
		if err != nil {
			r.log.Warn("pruning the join records failed", "group", obj.Name, "error", err)
		}
		// The instances of a request the status does not know, whose nodes
		// have joined: their names are names of instances of the group too,
		// so their nodes are not nodes without an instance.
		for _, name := range kept {
			awaitedNames[name] = true
		}
		r.recordSeen(ctx, obj.Name, o.instances)
	}
	nodes, err := r.Nodes.Nodes(ctx, spec.Datacenter, spec.Pool, spec.NodeClass)
	if err != nil {
		return 0, fmt.Errorf("listing the nodes of node group %s: %w", obj.Name, err)
	}
	// The node of an instance a scale down or a replacement deleted is not a
	// stray: it goes down and is purged.
	removing := map[string]bool{}
	if m := readRemoval(prevStatus); m != nil {
		removing[m.Name] = true
	}
	for _, m := range readRollout(prevStatus).Replacing {
		removing[m.Name] = true
	}
	// Nor is the node of an instance deleted for a join failure.
	for name := range readJoinState(prevStatus).deletedNames() {
		removing[name] = true
	}
	strays := matchNodes(obj.Name, o, nodes, removing, awaitedNames)

	// Nodes without an instance: reported, the foreign ones made ineligible.
	strayRecords, foreignCond, madeIneligible := r.handleStrays(ctx, obj, strays, prevStatus, o, now)
	netCond := r.networkCondition(ctx, spec)
	if netCond.Status == "False" && conditionStatusOf(prevStatus, CondNetworkCovered) != "False" {
		r.event(ctx, obj, api.ObjectEventTypeWarning, "NetworkNotCovered", netCond.Message)
	}

	// The join of the nodes: failed and late instances are deleted, slow ones
	// marked.
	js := r.trackJoins(ctx, obj, client, group, spec, o, prevStatus, now)

	// The instances of nodes that have been down for long are replaced.
	repaired := r.repairDown(ctx, obj, client, group, spec, o, &js, pend, !undecided, now)
	if c := repaired.cond; c.Status == "True" && (conditionStatusOf(prevStatus, CondRepairHeld) != "True" ||
		c.Reason == reasonReplacementFailed && conditionReasonOf(prevStatus, CondRepairHeld) != c.Reason) {
		r.event(ctx, obj, api.ObjectEventTypeWarning, CondRepairHeld, c.Message)
	}
	r.purgeDeleted(ctx, obj, &js, now)
	failing := js.isStopped(spec)
	isRepairing := repaired.last != nil
	if failing && (js.failedNow || !readJoinState(prevStatus).isStopped(spec)) {
		r.event(ctx, obj, api.ObjectEventTypeWarning, CondJoinFailing, joinCondition(js, spec, o, isRepairing, now).Message)
	}

	// Replace the outdated nodes; the old node of a replacement that surges
	// no longer counts in the scale.
	roll := r.roll(ctx, obj, client, group, spec, o, prevStatus, failing, now)

	// Remove the instances above the scale, one at a time.
	down := r.scaleDown(ctx, obj, client, group, spec, o, prevStatus, roll.state, now)

	// Ask for the instances that are missing.
	want := spec.replicas()
	_, _, _, live := o.counts()
	seq := r.nextRequest(obj, o.instances)
	// The instances of the request to ask for, by their index in it: the
	// first ones of a new request.
	var indexes []int
	missing := want - live - repaired.open
	isShort := missing > 0
	if failing {
		// Only a node that is down is still replaced (repair.go), and one instance is
		// tried from time to time (join.go).
		tries := repaired.tries
		if !isRepairing && js.isRetryDue(spec, o, now) {
			tries = 1
		}
		missing = min(missing, tries)
	}
	for i := 1; int64(i) <= missing; i++ {
		indexes = append(indexes, i)
	}
	// A request whose instances the listing still does not show after the
	// grace time is made again with its own number while the group is short,
	// so a provider that has them answers with them; when the group is not
	// short, such a request is forgotten. A provider that has none of them
	// left makes what the request names: so it names only instances no
	// listing has shown, and no more than what is missing now (pending.go).
	var again *pendingRequest
	if missing > 0 {
		for again == nil {
			p := r.overdueRequest(pend, now)
			if p == nil {
				break
			}
			unlisted, known := p.unlistedIndexes(r.cfg.Region, obj.Name)
			if !known || len(unlisted) == 0 {
				// The record does not say which names are free: the request
				// is forgotten, and what is missing is a new request.
				r.log.Warn("a request whose instances are not listed is not made again: its record does not name the listed ones",
					"group", obj.Name, "request", r.requestID(obj.Name, p.Number))
				pend = slices.DeleteFunc(pend, func(q *pendingRequest) bool { return q == p })
				continue
			}
			again, seq = p, p.Number
			indexes = unlisted[:min(int64(len(unlisted)), missing)]
		}
	} else if !isShort {
		pend = slices.DeleteFunc(pend, func(p *pendingRequest) bool { return p.overdue(now, r.cfg.ListGrace) })
	}
	provisioned := condition{Type: CondProvisioned, Status: "True", Reason: "Requested",
		Message: provisionedMessage(live, want, o.pending)}
	requested, createFailed, notAsked := false, false, false
	if undecided && want == live {
		provisioned.Message = fmt.Sprintf("%d instances; none is asked for until the autoscaler sets spec.replicas", live)
	}
	if failing && want > live {
		provisioned = condition{Type: CondProvisioned, Status: "False", Reason: CondJoinFailing,
			Message: fmt.Sprintf("%d instances for a scale of %d; while the nodes do not join, only single ones are asked for, see %s",
				live, want, CondJoinFailing)}
	}
	if repaired.open > 0 {
		provisioned.Message += "; none is asked for in the place of the replacement that failed (" + CondRepairHeld + ")"
	}
	if missing > 0 {
		reqID := r.requestID(obj.Name, seq)
		instances, issued, joined, err := r.describe(ctx, obj, spec, seq, indexes, now)
		switch {
		case err != nil:
			createFailed = true
			provisioned = condition{Type: CondProvisioned, Status: "False", Reason: "NoBootstrap", Message: err.Error()}
			r.event(ctx, obj, api.ObjectEventTypeWarning, "BootstrapFailed", err.Error())
		case len(instances) == 0:
			// Every instance left to ask for has joined: there is nothing a
			// provider could make of the request (an instance without a
			// bootstrap could not join), so it is not made.
			notAsked = true
			pend = r.joinedNotListed(ctx, obj, spec, pend, again, seq, slices.Max(indexes), joined, nodes, now)
		default:
			req := provider.CreateRequest{
				RequestID:  reqID,
				Instances:  instances,
				Parameters: spec.Node.Parameters,
				Labels: map[string]string{
					LabelRegion: r.cfg.Region, LabelPool: spec.Pool, LabelDatacenter: spec.Datacenter,
					LabelClass: spec.NodeClass, LabelNodeGroup: obj.Name, LabelRequest: reqID,
					LabelJoinRevision: spec.joinRevision(),
				},
			}
			created, err := client.Create(ctx, group, req)
			if err != nil {
				createFailed = true
				reason := provider.ReasonOf(err)
				provisioned = condition{Type: CondProvisioned, Status: "False", Reason: reasonName(reason),
					Message: fmt.Sprintf("provider %q could not create %d instances: %v", spec.Provider, len(req.Instances), err)}
				r.event(ctx, obj, api.ObjectEventTypeWarning, "CreateFailed", provisioned.Message)
				// A new node of a replacement that is refused: the old node
				// stays.
				r.surgeRefused(ctx, obj, roll.state, provisioned.Message, now)
				o.retiring = roll.state.retiring()
			} else {
				requested = true
				if failing {
					js.Since, js.Try = now, max(js.Try, seq)
					if !isRepairing {
						r.event(ctx, obj, api.ObjectEventTypeNormal, "JoinRetried", fmt.Sprintf(
							"%d nodes in a row did not join; one instance is tried (request %s)", js.Failures, reqID))
					}
				}
				// The addresses of the new instances, before their nodes
				// join: the endpoint waits for them.
				r.recordSeen(ctx, obj.Name, created)
				for _, inst := range created {
					if slices.ContainsFunc(o.instances, func(i provider.Instance) bool { return i.ID == inst.ID }) {
						continue // an instance of a repeated request
					}
					o.instances = append(o.instances, inst)
					if rd, ok := issued[inst.Name]; ok {
						r.event(ctx, obj, api.ObjectEventTypeNormal, "CertificateIssued",
							fmt.Sprintf("certificate %s of node %s, valid until %s", rd.Serial, inst.Name, rd.NotAfter.UTC().Format(time.RFC3339)))
					}
				}
				_, _, _, live = o.counts()
				provisioned.Message = provisionedMessage(live, want, o.pending)
				if again != nil {
					// The answer says what the request made; the grace time
					// of those the listing does not show starts again.
					r.event(ctx, obj, api.ObjectEventTypeWarning, "InstancesNotListed", fmt.Sprintf(
						"provider %q did not list %d instances of request %s in %s; the request was made again with the same ID and answered with %d instances",
						spec.Provider, again.unlisted(), req.RequestID, now.Sub(again.At).Round(time.Second), len(created)))
					again.answered(created, slices.Max(indexes), now)
					pend = complete(pend)
				} else {
					r.event(ctx, obj, api.ObjectEventTypeNormal, "InstancesRequested",
						fmt.Sprintf("asked provider %q for %d instances (request %s)", spec.Provider, len(req.Instances), req.RequestID))
					p := &pendingRequest{Number: seq}
					p.answered(created, slices.Max(indexes), now)
					pend = complete(append(pend, p))
				}
			}
		}
	}
	if c := r.notListed(obj.Name, spec.Provider, pend); c != nil && provisioned.Status == "True" {
		provisioned = *c
	}

	ready, joining, failed, _ := o.counts()
	err = r.writeStatus(ctx, obj, func(status map[string]any) {
		status["replicas"] = ready
		status["joining"] = joining
		status["failed"] = failed
		status["nodes"] = nodeRecords(o, down.removal, roll.state, now)
		if d := roll.state.doc(); d != nil {
			status["rollout"] = d
		} else {
			delete(status, "rollout")
		}
		rolling, rollBlocked := roll.state.conditions(spec, now)
		setCondition(status, rolling, now)
		setCondition(status, rollBlocked, now)
		if roll.state.Behind != nil {
			// Kept as it was while the group grows or shrinks.
			setCondition(status, *roll.state.Behind, now)
		}
		if down.removal != nil {
			status["removal"] = down.removal.doc()
		} else {
			delete(status, "removal")
		}
		if v := down.veto.doc(); v != nil {
			status["scaleDown"] = v
		} else {
			delete(status, "scaleDown")
		}
		setCondition(status, down.veto.condition(now), now)
		if o.capacity != nil {
			status["capacity"] = map[string]any{"cpu": o.capacity.CPU, "memory": o.capacity.Memory, "disk": o.capacity.Disk}
			status["allocatable"] = allocatable(*o.capacity, spec.Node.Reserved)
		}
		if requested || notAsked {
			// A request made again has its old number: the last one stays.
			// A request that was not made, because all of its instances have
			// joined, has used its number too.
			status["lastRequest"] = max(seq, lastRequest(status))
		}
		if d := pendingDocs(pend); d != nil {
			status["pendingRequests"] = d
		} else {
			delete(status, "pendingRequests")
		}
		status["join"] = js.doc()
		status["strayNodes"] = strayRecords
		if d := madeIneligible.docs(); d != nil {
			status["madeIneligible"] = d
		} else {
			delete(status, "madeIneligible")
		}
		setCondition(status, foreignCond, now)
		setCondition(status, netCond, now)
		setCondition(status, repaired.cond, now)
		repaired.last.put(status)
		setCondition(status, joinCondition(js, spec, o, isRepairing, now), now)
		status["observedGeneration"] = obj.Generation
		status[supportsKey] = supported()
		setCondition(status, condition{Type: CondProviderAvailable, Status: "True", Reason: "Available"}, now)
		setCondition(status, provisioned, now)
	})
	if err != nil {
		return 0, err
	}
	var requeue time.Duration
	switch {
	case createFailed:
		// The failure is in the condition and the event; the provider is
		// asked again after a while, not at the pace of the error backoff.
		requeue = r.cfg.RetryAfter
	case joining > 0 || len(o.slow) > 0 || notAsked:
		requeue = r.cfg.JoinCheck
	}
	var nextTry time.Duration
	if failing && !isRepairing {
		nextTry = js.nextTry(spec).Sub(now)
	}
	for _, d := range []time.Duration{down.requeue, roll.requeue, repaired.next, nextTry} {
		if d > 0 && (requeue == 0 || d < requeue) {
			requeue = d
		}
	}
	if v := down.veto; v.Vetoes > 0 && now.Before(v.RetryAfter) && requeue == 0 {
		// The condition turns False at retryAfter.
		requeue = v.RetryAfter.Sub(now)
	}
	return requeue, nil
}

// describe names the instances of a request with the indexes and renders the
// bootstrap of each, with the marks of the operator in the meta of its node.
// Without a bootstrap source the instances have names only (a provider that
// brings its own machines, tests). An instance that has joined (with the
// join, in a request made again) is left out of the request and returned in
// joined.
func (r *Reconciler) describe(ctx context.Context, obj *api.CustomObject, spec *groupSpec, seq int64, indexes []int,
	now time.Time) (out []provider.InstanceRequest, issued map[string]*bootstrap.Rendered, joined []string, err error) {

	var tmpl *bootstrap.Template
	if r.cfg.Bootstrap != nil {
		if tmpl, err = r.cfg.Bootstrap.Template(ctx); err != nil {
			return nil, nil, nil, fmt.Errorf("the bootstrap of the nodes is not available: %w", err)
		}
	}
	out = make([]provider.InstanceRequest, 0, len(indexes))
	issued = map[string]*bootstrap.Rendered{}
	for _, i := range indexes {
		name := instanceName(r.cfg.Region, obj.Name, seq, i)
		ir := provider.InstanceRequest{Name: name}
		if tmpl != nil {
			meta := maps.Clone(spec.Node.Meta)
			if meta == nil {
				meta = map[string]string{}
			}
			maps.Copy(meta, map[string]string{
				MetaCreatedBy: "nodescaler", MetaNodeGroup: obj.Name, MetaInstance: name,
				MetaRequest: r.requestID(obj.Name, seq), MetaCreatedAt: now.UTC().Format(time.RFC3339),
				MetaRevision: spec.templateRevision(), MetaGeneration: strconv.FormatInt(spec.Rolling.Generation, 10),
			})
			node := bootstrap.Node{Name: name, Datacenter: spec.Datacenter, Pool: spec.Pool, Class: spec.NodeClass, Meta: meta}
			if r.cfg.Join != nil {
				// The node makes its key and fetches its certificate.
				ticket, err := r.cfg.Join.Ticket(ctx, obj.Name, r.requestID(obj.Name, seq), name, spec.joinDeadline()+joinSlack)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("the join of %s: %w", name, err)
				}
				if ticket.Token == "" {
					// An instance of a request made again that has joined:
					// it needs no token, and a provider that has it answers
					// with it, named or not. It is not named: a provider
					// that has no instance of the request left would make
					// it, without a bootstrap, and it could not join.
					joined = append(joined, name)
					continue
				}
				if spec.Join.KeyStore != "" {
					ticket.KeyStore = spec.Join.KeyStore
				}
				rd, err := tmpl.RenderJoin(node, ticket)
				if err != nil {
					return nil, nil, nil, err
				}
				ir.Bootstrap = &provider.Bootstrap{UserData: rd.UserData}
				out = append(out, ir)
				continue
			}
			rd, err := tmpl.Render(node)
			if err != nil {
				return nil, nil, nil, err
			}
			ir.Bootstrap = &provider.Bootstrap{UserData: rd.UserData}
			issued[name] = rd
		}
		out = append(out, ir)
	}
	return out, issued, joined, nil
}

// joinedNotListed deals with a request that is not made because every
// instance left to ask for has joined (joined, of request seq, the highest
// index asked) while the listing does not show them. While each of them has
// a ready node, they are instances the group has: a request of the status
// (again) stays and its grace time starts again, and a request the status
// does not know (its status write was lost, and the join records of its
// instances were kept: joinedOfUnknownRequest) gets its record now, as after
// an answer. Otherwise the request is forgotten. The number of the request
// counts as used either way, and what the group is still short of is asked
// for in a new request. It returns the pending requests.
func (r *Reconciler) joinedNotListed(ctx context.Context, obj *api.CustomObject, spec *groupSpec, pend []*pendingRequest,
	again *pendingRequest, seq int64, asked int, joined []string, nodes []Node, now time.Time) []*pendingRequest {

	ready := len(joined) > 0
	for _, name := range joined {
		ready = ready && slices.ContainsFunc(nodes, func(n Node) bool { return n.Instance == name && n.Ready })
	}
	reqID := r.requestID(obj.Name, seq)
	if !ready {
		r.log.Warn("a request is not made and forgotten: the instances left to ask for have joined, and not all of their nodes are ready",
			"group", obj.Name, "request", reqID, "instances", joined)
		return slices.DeleteFunc(pend, func(p *pendingRequest) bool { return p == again })
	}
	if again == nil {
		return append(pend, &pendingRequest{Number: seq, Count: int64(len(joined)), Asked: int64(asked), At: now, Asks: 1})
	}
	r.event(ctx, obj, api.ObjectEventTypeWarning, "InstancesNotListed", fmt.Sprintf(
		"provider %q did not list %d instances of request %s in %s; their nodes have joined and are ready, so the request is not made again",
		spec.Provider, len(joined), reqID, now.Sub(again.At).Round(time.Second)))
	again.waited(now)
	return pend
}

// The names of the instances. A name is a host name (lower case letters,
// digits and dashes, at most 63 characters): <base>-<request>-<i>, where the
// base says which group of which region the instance is of. No two pairs of
// a region and a group have the same base (review findings CON-6l: Edge_Pool
// and edge-pool both had edge-pool, so both named a machine edge-pool-1-1,
// and the two machines shared one join record; CON-6n: the same group name
// in two regions that use one group of a provider gave the same names):
//
//   - the plain base is <region>-<group> (eu-workers-dc1-3-1). It is used
//     when the region is a host name without a dash, the group is a host
//     name, the base has at most maxPlainBase characters and does not end
//     like a mark. A region without a dash ends at the first dash of the
//     base, so the base says which region and which group it is of;
//   - any other pair gets a mark: the region and the group are made host
//     names (lower case, a dash for every other character) and joined with a
//     dash, cut to headLen characters, and followed by the first markLen hex
//     digits of the SHA-256 of the exact region, a zero byte and the exact
//     group name (eu-edge-pool-c26f0640-1-1 for Edge_Pool in eu). A region
//     with a dash is such a pair: eu-west and workers would otherwise have
//     the base of eu and west-workers.
//
// A plain base never ends like a mark, so it is not the base another pair
// gets with its mark; two bases with a mark are the same only when the marks
// are.
const (
	// maxInstanceName is the longest name of an instance (a DNS label).
	maxInstanceName = 63
	// maxPlainBase is the longest base. It leaves 24 characters for the
	// numbers: every request number with up to 999 instances.
	maxPlainBase = 39
	// markLen is the length of the mark of a pair; headLen what is left of
	// the base before it and its dash.
	markLen = 8
	headLen = maxPlainBase - markLen - 1
)

// markEnd is how a base with a mark ends.
var markEnd = regexp.MustCompile(`-[0-9a-f]{8}$`)

// hostName makes a region or a group name a host name: lower case, a dash
// for every character that is not a letter or a digit, none at the ends.
func hostName(group string) string {
	var b strings.Builder
	for _, c := range strings.ToLower(group) {
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			b.WriteRune(c)
		default:
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

// plainBase returns <region>-<group>, and whether it is the base of the
// instances of the group as it is.
func plainBase(region, group string) (string, bool) {
	base := region + "-" + group
	return base, region != "" && group != "" && hostName(region) == region && !strings.Contains(region, "-") &&
		hostName(group) == group && len(base) <= maxPlainBase && !markEnd.MatchString(base)
}

// baseHead is the start of the base of a pair that gets a mark: the region
// and the group as host names, cut to at most n characters.
func baseHead(region, group string, n int) string {
	head := hostName(region)
	if g := hostName(group); g != "" {
		head = strings.TrimLeft(head+"-"+g, "-")
	}
	if len(head) > n {
		head = strings.TrimRight(head[:max(n, 0)], "-")
	}
	if head == "" {
		head = "node"
	}
	return head
}

// instanceBase is the base of the names of the instances of a group of a
// region, of at most room characters (room is maxPlainBase or more for every
// request an operator makes; a shorter one cuts the head, never the mark).
func instanceBase(region, group string, room int) string {
	if base, ok := plainBase(region, group); ok && len(base) <= room {
		return base
	}
	sum := sha256.Sum256([]byte(region + "\x00" + group))
	return baseHead(region, group, min(headLen, room-markLen-1)) + "-" + hex.EncodeToString(sum[:])[:markLen]
}

// instanceName is the name of the i-th instance of a request of the group of
// the region.
func instanceName(region, group string, seq int64, i int) string {
	suffix := fmt.Sprintf("-%d-%d", seq, i)
	return instanceBase(region, group, maxInstanceName-len(suffix)) + suffix
}

// instanceKey is how an instance is matched with its node: the name the
// operator gave it, or the provider's ID for an instance without one.
func instanceKey(inst provider.Instance) string {
	if inst.Name != "" {
		return inst.Name
	}
	return inst.ID
}

// unavailable reports a provider that can't be used and tries again later.
func (r *Reconciler) unavailable(ctx context.Context, obj *api.CustomObject, reason, message string) (time.Duration, error) {
	now := r.now()
	err := r.writeStatus(ctx, obj, func(status map[string]any) {
		status["observedGeneration"] = obj.Generation
		setCondition(status, condition{Type: CondProviderAvailable, Status: "False", Reason: reason, Message: message}, now)
	})
	return r.cfg.RetryAfter, err
}

// requestID is the ID of the request with the number.
func (r *Reconciler) requestID(group string, seq int64) string {
	return r.cfg.Region + "/" + group + "/" + strconv.FormatInt(seq, 10)
}

// nextRequest is the number of the next request: one more than the last in
// the status and the last one an instance was created by. When a request
// created instances and its number could not be written to the status, the
// instances still carry it, so a later request gets a new number; when the
// instances are not listed yet, the number is used again, and the provider
// answers with the instances of the first request. When the number was
// written and the instances are not listed yet, the request is in
// status.pendingRequests and its instances count as live (pending.go). status.repair
// and status.join name requests too, whose instances can be deleted by now: a
// replacement is known by a number above the one in status.repair.
func (r *Reconciler) nextRequest(obj *api.CustomObject, instances []provider.Instance) int64 {
	status := normalize(obj.Status)
	last := lastNumber(status)
	for _, inst := range instances {
		if n, ok := r.requestNumber(obj.Name, inst.RequestID); ok {
			last = max(last, n)
		}
	}
	return last + 1
}

// lastNumber is the largest number of a request that the status names, 0 for none.
func lastNumber(status map[string]any) int64 {
	last := max(lastRequest(status), readJoinState(status).Try)
	if repaired := readLastRepair(status); repaired != nil {
		last = max(last, repaired.Request)
	}
	return last
}

// requestNumber is the number of the request with the ID, when it is one of the group.
func (r *Reconciler) requestNumber(group, id string) (int64, bool) {
	number, ok := strings.CutPrefix(id, r.cfg.Region+"/"+group+"/")
	n, err := strconv.ParseInt(number, 10, 64)
	return n, ok && err == nil
}

// nodeRecords is status.nodes: an entry per instance with its node, the phase
// of the one a scale down removes (removing) and of those being replaced
// (replacing).
func nodeRecords(o *observed, m *removal, ro *rollout, now time.Time) []any {
	insts := slices.Clone(o.instances)
	slices.SortFunc(insts, func(a, b provider.Instance) int { return strings.Compare(a.ID, b.ID) })
	out := make([]any, 0, len(insts))
	for _, inst := range insts {
		rec := map[string]any{
			"instance": inst.ID, "state": inst.State, "request": inst.RequestID,
			"created": inst.CreatedAt.UTC().Format(time.RFC3339),
		}
		if inst.Reason != "" {
			rec["reason"] = inst.Reason
		}
		if n, ok := o.nodeOf[instanceKey(inst)]; ok {
			rec["node"] = n.ID
			rec["ready"] = n.Ready
		} else {
			// Only the time to join is counted from it, and the entries are what limits the size
			// of a group. Without its fraction the time would begin up to a second earlier.
			rec["seen"] = now.Add(-o.age(inst, now)).UTC().Format(time.RFC3339Nano)
		}
		if o.slow[inst.ID] {
			rec["slow"] = true
		}
		if m != nil && m.Instance == inst.ID {
			rec["removing"] = m.Phase
		}
		if ro != nil {
			if rep := ro.find(inst.ID); rep != nil {
				rec["replacing"] = rep.Phase
			}
		}
		out = append(out, rec)
	}
	return out
}

// allocatable is the capacity less the reserved resources.
func allocatable(c provider.Capacity, reserved *nodeResource) map[string]any {
	var res nodeResource
	if reserved != nil {
		res = *reserved
	}
	return map[string]any{
		"cpu":    max(c.CPU-res.CPU, 0),
		"memory": max(c.Memory-res.Memory, 0),
		"disk":   max(c.Disk-res.Disk, 0),
	}
}

// reasonName is the CamelCase reason of a condition for a provider reason.
func reasonName(reason string) string {
	switch reason {
	case provider.ReasonQuota:
		return "Quota"
	case provider.ReasonNoCapacity:
		return "NoCapacity"
	case provider.ReasonInvalid:
		return "Invalid"
	}
	return "ProviderError"
}

// event writes an event to the log of the group; a failure is logged only.
func (r *Reconciler) event(ctx context.Context, obj *api.CustomObject, typ, reason, message string) {
	if r.leading(ctx) != nil {
		// An operator that may no longer lead says nothing: its events
		// would be about what it did not do.
		return
	}
	err := r.Objects.RecordObjectEvents(ctx, NodeGroupKind, obj.Namespace, obj.Name,
		[]*api.ObjectEvent{{Type: typ, Reason: reason, Message: message}})
	if err != nil {
		r.log.Warn("writing an event failed", "group", obj.Name, "reason", reason, "error", err)
	}
}
