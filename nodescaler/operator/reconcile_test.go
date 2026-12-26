// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	provider "github.com/bacanoo-io/norca-platform/provider/node"
	"github.com/bacanoo-io/norca-platform/providers/mock"
	"github.com/bacanoo-io/norca/norca/api"
	"github.com/bacanoo-io/norca/norca/controller"
	"github.com/bacanoo-io/norca/norca/controller/fake"
)

// fakeNodes is a NodeLister with the nodes set by the test. A node's detail
// (meta, allocations, drain) is in details; a node without one is empty.
type fakeNodes struct {
	mu         sync.Mutex
	nodes      []Node
	ineligible []string
	details    map[string]*NodeDetail
	drains     []string
	onDrain    func() // called after each start of a drain
	drainErr   error  // the answer of a drain that starts all the same
	canceled   []string
	stopped    []string // drains stopped, the node left ineligible
	purged     []string
	// irreplaceable names the jobs whose allocations could not be placed
	// again without their node.
	irreplaceable map[string]bool
	// unplaced names the jobs whose stopped allocations wait for a place.
	unplaced map[string]bool
	// before is what is kept of each node before its drain. A job that it names lost no
	// work when the operator gives it back.
	before []GroupBefore
	// services are the services of the allocations, by allocation ID.
	services map[string]allocServices

	// plans says that the servers know the question before a drain. noPlace names
	// the jobs whose allocations have no other place by their answer, unread the ones
	// of these that the operator may not read, and planErr is their error. asked are
	// the nodes they were asked for.
	plans           bool
	noPlace, unread map[string]bool
	// waiting is the failed work of a node that waits for its reschedule delay. The
	// plan of the servers has it, and Detail has not.
	waiting   map[string][]NodeAlloc
	unchecked int
	unheard   int // allocations with a place only on nodes that a new leader has not heard of
	planErr   error
	asked     []string
	// places is how many allocations of a job the other nodes take: the servers
	// give them to the work of the nodes that go first.
	places map[string]int
	// lateMeta says that a node tells the servers its new meta later (reportMeta).
	lateMeta bool
	late     map[string]map[string]*string
}

// isGoing reports a node that drains or leaves the load balancers, as the servers see it.
func (f *fakeNodes) isGoing(id string) bool {
	d := f.detail(id)
	return d.Draining || !d.Eligible && d.Meta[MetaLeaving] == "true"
}

// reportMeta gives the servers the meta that the nodes hold back.
func (f *fakeNodes) reportMeta() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, meta := range f.late {
		f.setMeta(id, meta)
	}
	f.late = nil
}

func (f *fakeNodes) DrainPlan(_ context.Context, id string) (*DrainPlan, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.plans {
		return nil, ErrNoDrainPlan
	}
	f.asked = append(f.asked, id)
	if f.planErr != nil {
		return nil, f.planErr
	}
	plan := &DrainPlan{Unchecked: f.unchecked + f.unheard, Unheard: f.unheard}
	places := maps.Clone(f.places)
	for _, n := range f.nodes {
		if n.ID == id || !f.isGoing(n.ID) {
			continue
		}
		for _, a := range f.detail(n.ID).Allocs {
			if left, ok := places[a.JobID]; ok {
				places[a.JobID] = max(left-1, 0)
			}
		}
	}
	for _, a := range slices.Concat(f.detail(id).Allocs, f.waiting[id]) {
		if left, ok := places[a.JobID]; ok {
			if places[a.JobID]--; left > 0 {
				continue
			}
			plan.Unplaced = append(plan.Unplaced, PlannedAlloc{a, "memory on 2 nodes"})
			continue
		}
		switch {
		case f.unread[a.JobID]:
			plan.Hidden++
		case f.noPlace[a.JobID] || f.irreplaceable[a.JobID]:
			plan.Unplaced = append(plan.Unplaced, PlannedAlloc{a, "memory on 2 nodes"})
		}
	}
	return plan, nil
}

// allocServices are the services of an allocation and its shutdown_delay.
type allocServices struct {
	names []string
	delay time.Duration
}

func (f *fakeNodes) SetMeta(_ context.Context, id string, meta map[string]*string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lateMeta {
		if f.late == nil {
			f.late = map[string]map[string]*string{}
		}
		f.late[id] = meta
		return nil
	}
	f.setMeta(id, meta)
	return nil
}

func (f *fakeNodes) setMeta(id string, meta map[string]*string) {
	d := f.detail(id)
	if d.Meta == nil {
		d.Meta = map[string]string{}
	}
	for k, v := range meta {
		if v == nil {
			delete(d.Meta, k)
		} else {
			d.Meta[k] = *v
		}
	}
}

func (f *fakeNodes) AllocServices(_ context.Context, a NodeAlloc) ([]string, time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.services[a.ID]
	return s.names, s.delay, nil
}

func (f *fakeNodes) SetIneligible(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ineligible = append(f.ineligible, id)
	f.setEligible(id, false)
	return nil
}

func (f *fakeNodes) setEligible(id string, eligible bool) {
	for i := range f.nodes {
		if f.nodes[i].ID == id {
			f.nodes[i].Eligible = eligible
		}
	}
	if d := f.details[id]; d != nil {
		d.Eligible = eligible
	}
}

func (f *fakeNodes) detail(id string) *NodeDetail {
	if f.details == nil {
		f.details = map[string]*NodeDetail{}
	}
	d := f.details[id]
	if d == nil {
		d = &NodeDetail{Ready: true, Eligible: true}
		for _, n := range f.nodes {
			if n.ID == id {
				d.Ready, d.Eligible = n.Ready, n.Eligible
			}
		}
		f.details[id] = d
	}
	return d
}

func (f *fakeNodes) Detail(_ context.Context, id string) (*NodeDetail, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	found := false
	for _, n := range f.nodes {
		found = found || n.ID == id
	}
	if !found {
		return nil, ErrNodeNotFound
	}
	d := *f.detail(id)
	return &d, nil
}

func (f *fakeNodes) Drain(_ context.Context, id string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drains = append(f.drains, id)
	d := f.detail(id)
	if !d.Draining {
		d.DrainStarted = time.Now()
	}
	d.Draining, d.LastDrain = true, "draining"
	f.setEligible(id, false)
	if f.onDrain != nil {
		f.onDrain()
	}
	return f.drainErr
}

// finishDrain completes the drain of a node: its allocations are gone.
func (f *fakeNodes) finishDrain(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.detail(id)
	d.Draining, d.LastDrain, d.DrainEnded, d.Allocs = false, "complete", time.Now(), nil
}

func (f *fakeNodes) CancelDrain(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.canceled = append(f.canceled, id)
	d := f.detail(id)
	d.Draining, d.LastDrain = false, "canceled"
	f.setEligible(id, true)
	return nil
}

func (f *fakeNodes) StopDrain(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = append(f.stopped, id)
	d := f.detail(id)
	d.Draining, d.LastDrain = false, "canceled"
	return nil
}

func (f *fakeNodes) SetEligible(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setEligible(id, true)
	return nil
}

func (f *fakeNodes) Purge(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purged = append(f.purged, id)
	f.nodes = slices.DeleteFunc(f.nodes, func(n Node) bool { return n.ID == id })
	delete(f.details, id)
	return nil
}

func (f *fakeNodes) Replaceable(_ context.Context, a NodeAlloc, _ string) (bool, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.irreplaceable[a.JobID] {
		return false, "job " + a.JobID + " needs a node of its own", nil
	}
	return true, "", nil
}

func (f *fakeNodes) Unplaced(_ context.Context, stopped []NodeAlloc, before []GroupBefore) ([]NodeAlloc, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []NodeAlloc
	for _, a := range stopped {
		if f.unplaced[a.JobID] && findBefore(before, a) == nil {
			out = append(out, a)
		}
	}
	return out, nil
}

func (f *fakeNodes) Before(context.Context, []NodeAlloc) ([]GroupBefore, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.before, nil
}

// setDetail sets what a node reports.
func (f *fakeNodes) setDetail(id string, d NodeDetail) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.details == nil {
		f.details = map[string]*NodeDetail{}
	}
	f.details[id] = &d
}

// down marks a node down.
func (f *fakeNodes) down(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.nodes {
		if f.nodes[i].ID == id {
			f.nodes[i].Ready = false
		}
	}
	f.detail(id).Ready = false
}

// downSince marks a node down since a time, as the servers report it.
func (f *fakeNodes) downSince(id string, since time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.nodes {
		if f.nodes[i].ID == id {
			f.nodes[i].Ready = false
			f.nodes[i].DownSince = since
		}
	}
	f.detail(id).Ready = false
}

// up marks a node that was down as ready.
func (f *fakeNodes) up(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.nodes {
		if f.nodes[i].ID == id {
			f.nodes[i].Ready, f.nodes[i].DownSince = true, time.Time{}
		}
	}
	f.detail(id).Ready = true
}

func (f *fakeNodes) madeIneligible() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ineligible...)
}

func (f *fakeNodes) Nodes(context.Context, string, string, string) ([]Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Node(nil), f.nodes...), nil
}

func (f *fakeNodes) set(nodes ...Node) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nodes = nodes
}

// env is a reconciler on a fake backend, with a mock provider served over
// HTTP and registered as the NodeProvider "mock".
type env struct {
	skew    time.Duration // how far the clock of the operator is ahead
	t       *testing.T
	backend *fake.Backend
	nodes   *fakeNodes
	mock    *mock.Provider
	// lag is what the operator calls: the mock, with a listing that can lag
	// behind its creates.
	lag *laggingProvider
	r   *Reconciler
	now time.Time
	url string
}

// laggingProvider is the mock provider behind a listing that may not show
// every instance yet, as the list call of a platform lags behind its creates.
// It records the IDs of the requests it was asked to create.
type laggingProvider struct {
	provider.Provider

	mu       sync.Mutex
	hidden   func(provider.Instance) bool // the instances the listing does not show
	requests []string
	last     provider.CreateRequest // the last create request
	lose     bool                   // the answer of the next create is lost
	unnamed  bool                   // the listing does not name the requests of the instances
}

// loseNextAnswer makes the next create happen and its answer fail.
func (l *laggingProvider) loseNextAnswer() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lose = true
}

// lastRequest returns the last create request.
func (l *laggingProvider) lastRequest() provider.CreateRequest {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

// hide sets the instances the listing does not show; nil shows all.
func (l *laggingProvider) hide(hidden func(provider.Instance) bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.hidden = hidden
}

// asked returns the IDs of the create requests so far.
func (l *laggingProvider) asked() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.requests)
}

func (l *laggingProvider) Group(ctx context.Context, group string, params map[string]any) (*provider.Group, error) {
	g, err := l.Provider.Group(ctx, group, params)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.hidden != nil {
		g.Instances = slices.DeleteFunc(g.Instances, l.hidden)
	}
	for i := range g.Instances {
		if l.unnamed {
			g.Instances[i].RequestID = ""
		}
	}
	return g, nil
}

func (l *laggingProvider) Create(ctx context.Context, group string, req provider.CreateRequest) ([]provider.Instance, error) {
	l.mu.Lock()
	l.requests = append(l.requests, req.RequestID)
	l.last = req
	lose := l.lose
	l.lose = false
	l.mu.Unlock()
	created, err := l.Provider.Create(ctx, group, req)
	if err == nil && lose {
		return nil, errors.New("the connection was reset")
	}
	return created, err
}

func newEnv(t *testing.T, token string) *env {
	t.Helper()
	return newEnvMax(t, token, 5)
}

// newEnvMax is newEnv with a group of the provider that has at most so many instances.
func newEnvMax(t *testing.T, token string, most int) *env {
	t.Helper()
	e := &env{t: t, backend: fake.New(), nodes: &fakeNodes{},
		now: time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)}
	e.mock = mock.New(map[string]mock.GroupConfig{
		"dc1": {Capacity: provider.Capacity{CPU: 4000, Memory: 8192, Disk: 40000}, Max: most},
	})
	e.mock.Now = func() time.Time { return e.now }
	e.lag = &laggingProvider{Provider: e.mock}
	srv := httptest.NewServer(provider.NewHandler(e.lag, token, nil))
	t.Cleanup(srv.Close)
	e.url = srv.URL
	e.r = e.newReconciler()
	e.registerProvider(e.now, "")
	return e
}

// newReconciler returns an operator that knows only what is stored.
func (e *env) newReconciler() *Reconciler {
	r := NewReconciler(e.backend, e.nodes, Config{
		Region: "eu", AllowHTTP: true, Now: func() time.Time { return e.now.Add(e.skew) },
	})
	r.providers.cacheFor = 0
	return r
}

func (e *env) registerProvider(heartbeat time.Time, tokenVariable string) {
	spec := map[string]any{"endpoint": e.url, "groups": []any{map[string]any{"name": "dc1"}}}
	if tokenVariable != "" {
		spec["token_variable"] = tokenVariable
	}
	// An apply does not write the status: the heartbeat is a status write,
	// as the registrar of a provider does it.
	e.backend.PutObject(&api.CustomObject{Group: "norca.io", Kind: "NodeProvider", Name: "mock", Spec: spec})
	if _, err := e.backend.UpdateObjectStatus(context.Background(), NodeProviderKind, "", "mock",
		map[string]any{"heartbeat": heartbeat.Format(time.RFC3339)}, 0); err != nil {
		e.t.Fatal(err)
	}
}

// putGroup writes a node group with the replicas.
func (e *env) putGroup(replicas int, extra map[string]any) {
	spec := map[string]any{
		"pool": "workers", "datacenter": "dc1", "min": 1, "max": 10, "replicas": replicas,
		"provider": "mock", "enabled": true,
		"node": map[string]any{"reserved": map[string]any{"cpu": 100, "memory": 192}},
	}
	maps.Copy(spec, extra)
	cur := e.backend.GetObject(NodeGroupKind, "", "workers-dc1")
	obj := &api.CustomObject{Group: "norca.io", Kind: "NodeGroup", Name: "workers-dc1", Spec: spec}
	if cur != nil {
		obj.Status = cur.Status
	}
	e.backend.PutObject(obj)
}

func (e *env) reconcile() time.Duration {
	e.t.Helper()
	d, err := e.r.Reconcile(context.Background(), controller.ObjectKey{Name: "workers-dc1"})
	if err != nil {
		e.t.Fatal(err)
	}
	return d
}

func (e *env) status() map[string]any {
	return normalize(e.backend.GetObject(NodeGroupKind, "", "workers-dc1").Status)
}

func (e *env) setStatus(status map[string]any) {
	e.t.Helper()
	if _, err := e.backend.UpdateObjectStatus(context.Background(), NodeGroupKind, "", "workers-dc1", status, 0); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) instances() []provider.Instance {
	g, err := e.mock.Group(context.Background(), "dc1", nil)
	if err != nil {
		e.t.Fatal(err)
	}
	return g.Instances
}

func conditionOf(status map[string]any, typ string) map[string]any {
	list, _ := status["conditions"].([]any)
	for _, c := range list {
		if m, ok := c.(map[string]any); ok && m["type"] == typ {
			return m
		}
	}
	return nil
}

func (e *env) hasEvent(reason string) bool {
	for _, ev := range e.backend.ObjectEvents(NodeGroupKind, "", "workers-dc1") {
		if ev.Reason == reason {
			return true
		}
	}
	return false
}

func TestReconcile_ScaleUpAndJoin(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(3, nil)

	// Three instances are asked for, in one request.
	if d := e.reconcile(); d != e.r.cfg.JoinCheck {
		t.Fatalf("requeue %v, want the join check", d)
	}
	insts := e.instances()
	if len(insts) != 3 {
		t.Fatalf("instances: %+v", insts)
	}
	for _, inst := range insts {
		if inst.RequestID != "eu/workers-dc1/1" || inst.Labels[LabelNodeGroup] != "workers-dc1" ||
			inst.Labels[LabelRegion] != "eu" || inst.Labels[LabelPool] != "workers" {
			t.Fatalf("instance: %+v", inst)
		}
	}
	st := e.status()
	if st["replicas"] != 0.0 || st["joining"] != 3.0 || st["failed"] != 0.0 || st["lastRequest"] != 1.0 {
		t.Fatalf("status: %+v", st)
	}
	if c := st["capacity"].(map[string]any); c["cpu"] != 4000.0 || c["memory"] != 8192.0 {
		t.Fatalf("capacity: %+v", c)
	}
	if a := st["allocatable"].(map[string]any); a["cpu"] != 3900.0 || a["memory"] != 8000.0 {
		t.Fatalf("allocatable: %+v", a)
	}
	if c := conditionOf(st, CondProviderAvailable); c["status"] != "True" {
		t.Fatalf("ProviderAvailable: %+v", c)
	}
	if c := conditionOf(st, CondProvisioned); c["status"] != "True" {
		t.Fatalf("Provisioned: %+v", c)
	}
	if !e.hasEvent("InstancesRequested") {
		t.Fatal("no InstancesRequested event")
	}

	// The next look asks for nothing more.
	e.reconcile()
	if n := len(e.instances()); n != 3 {
		t.Fatalf("asked again: %d instances", n)
	}

	// Two nodes join: two ready, one joining.
	e.nodes.set(Node{ID: "n1", Instance: insts[0].Name, Ready: true}, Node{ID: "n2", Instance: insts[1].Name, Ready: true},
		Node{ID: "other", Instance: "", Ready: true})
	e.reconcile()
	st = e.status()
	if st["replicas"] != 2.0 || st["joining"] != 1.0 {
		t.Fatalf("after the join: %+v", st)
	}

	// The scale is raised: a new request for the one that is missing.
	e.putGroup(4, nil)
	e.reconcile()
	if n := len(e.instances()); n != 4 {
		t.Fatalf("after the raise: %d instances", n)
	}
	if st := e.status(); st["lastRequest"] != 2.0 {
		t.Fatalf("lastRequest: %+v", st["lastRequest"])
	}
}

func TestReconcile_KeepsTheDecisionOfTheAutoscaler(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, nil)
	decision := map[string]any{"replicas": 2.0, "check": "blocked-demand"}
	obj := e.backend.GetObject(NodeGroupKind, "", "workers-dc1")
	if _, err := e.backend.UpdateObjectStatus(context.Background(), NodeGroupKind, "", "workers-dc1",
		map[string]any{"decision": decision}, obj.ModifyIndex); err != nil {
		t.Fatal(err)
	}
	e.reconcile()
	if st := e.status(); st["decision"] == nil || st["joining"] != 2.0 {
		t.Fatalf("status: %+v", st)
	}
}

// racingBackend writes a decision, as the autoscaler would, between the read
// and the first status write of the operator.
type racingBackend struct {
	*fake.Backend
	once sync.Once
}

func (b *racingBackend) UpdateObjectStatus(ctx context.Context, kind controller.Kind, ns, name string, status map[string]any, cas uint64) (*api.CustomObject, error) {
	b.once.Do(func() {
		cur := b.GetObject(kind, ns, name)
		st := normalize(cur.Status)
		st["decision"] = map[string]any{"replicas": 2.0}
		if _, err := b.Backend.UpdateObjectStatus(ctx, kind, ns, name, st, 0); err != nil {
			panic(err)
		}
	})
	return b.Backend.UpdateObjectStatus(ctx, kind, ns, name, status, cas)
}

func TestReconcile_StatusWriteThatLosesKeepsTheOtherWriter(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, nil)
	racing := &racingBackend{Backend: e.backend}
	e.r.Objects = racing
	e.reconcile()
	st := e.status()
	if st["decision"] == nil {
		t.Fatalf("the decision written meanwhile is lost: %+v", st)
	}
	if st["joining"] != 2.0 {
		t.Fatalf("the operator's fields are missing: %+v", st)
	}
}

func TestReconcile_ProviderNotAvailable(t *testing.T) {
	e := newEnv(t, "")

	// An unknown provider.
	e.putGroup(2, map[string]any{"provider": "nowhere"})
	if d := e.reconcile(); d != e.r.cfg.RetryAfter {
		t.Fatalf("requeue %v", d)
	}
	if c := conditionOf(e.status(), CondProviderAvailable); c["status"] != "False" || c["reason"] != "UnknownProvider" {
		t.Fatalf("condition: %+v", c)
	}

	// A heartbeat older than the TTL.
	e.putGroup(2, nil)
	e.registerProvider(e.now.Add(-10*time.Minute), "")
	e.r = e.newReconciler() // one that did not see it change
	e.reconcile()
	if c := conditionOf(e.status(), CondProviderAvailable); c["reason"] != "ProviderUnavailable" {
		t.Fatalf("condition: %+v", c)
	}
	if n := len(e.instances()); n != 0 {
		t.Fatalf("instances asked from an unavailable provider: %d", n)
	}

	// A group the provider does not offer.
	e.registerProvider(e.now, "")
	e.putGroup(2, map[string]any{"group": "dc9"})
	e.reconcile()
	if c := conditionOf(e.status(), CondProviderAvailable); c["reason"] != "UnknownGroup" {
		t.Fatalf("condition: %+v", c)
	}
}

func TestReconcile_QuotaIsReportedAndRetried(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(7, nil) // the mock group has at most 5
	if d := e.reconcile(); d != e.r.cfg.RetryAfter {
		t.Fatalf("requeue %v", d)
	}
	c := conditionOf(e.status(), CondProvisioned)
	if c["status"] != "False" || c["reason"] != "Quota" {
		t.Fatalf("condition: %+v", c)
	}
	if !e.hasEvent("CreateFailed") {
		t.Fatal("no CreateFailed event")
	}
	if n := len(e.instances()); n != 0 {
		t.Fatalf("instances: %d", n)
	}
}

func TestReconcile_RequestAfterALostStatusWrite(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, nil)
	// The instances are created, the status write fails.
	e.backend.FailNext("UpdateObjectStatus", errors.New("the servers are away"))
	if _, err := e.r.Reconcile(context.Background(), controller.ObjectKey{Name: "workers-dc1"}); err == nil {
		t.Fatal("the failed status write is not an error")
	}
	// The next look finds them: nothing more is asked for.
	e.reconcile()
	if n := len(e.instances()); n != 2 {
		t.Fatalf("instances: %d", n)
	}
	// A later raise gets a new request number from the instances, not the
	// number of the lost write again.
	if st := e.status(); st["lastRequest"] != nil {
		t.Fatalf("lastRequest was written: %+v", st["lastRequest"])
	}
	e.putGroup(3, nil)
	e.reconcile()
	insts := e.instances()
	if len(insts) != 3 || insts[2].RequestID == insts[0].RequestID {
		t.Fatalf("instances: %+v", insts)
	}
}

// A create whose answer was lost, asked again while the provider does not
// list its instances yet (or by a second leader that saw what the first one
// saw), creates nothing more: the request has the same ID, and the provider
// answers with the instances of the first one (review finding CON-6b).
func TestReconcile_LostCreateAnswerCreatesOnce(t *testing.T) {
	e := newEnv(t, "")
	inner := provider.NewHandler(e.mock, "", nil)
	var answered, hide atomic.Bool
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost {
			posts.Add(1)
		}
		rec := httptest.NewRecorder()
		inner.ServeHTTP(rec, req)
		switch {
		case req.Method == http.MethodPost && !answered.Swap(true):
			// Created, but the answer is lost.
			http.Error(w, "the connection was reset", http.StatusBadGateway)
			return
		case req.Method == http.MethodGet && hide.Load():
			// The listing does not show the new instances yet.
			var g provider.Group
			if err := json.Unmarshal(rec.Body.Bytes(), &g); err == nil && g.Name != "" {
				g.Instances = []provider.Instance{}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(g)
				return
			}
		}
		maps.Copy(w.Header(), rec.Header())
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	}))
	t.Cleanup(srv.Close)
	e.url = srv.URL
	e.registerProvider(e.now, "")

	e.putGroup(2, nil)
	e.reconcile()
	if n := len(e.instances()); n != 2 {
		t.Fatalf("instances after the first request: %d", n)
	}
	hide.Store(true)
	e.reconcile()
	hide.Store(false)
	insts := e.instances()
	if len(insts) != 2 || insts[0].RequestID != insts[1].RequestID {
		t.Fatalf("the request was made twice: %+v", insts)
	}
	if n := posts.Load(); n != 2 {
		t.Fatalf("%d create calls, want 2 (the request asked again)", n)
	}
}

// An operator that may no longer lead asks the provider for nothing, drains
// no node and writes no status (review finding CON-6b: a reconcile that went
// on after the lease could pass to another instance created and deleted
// machines).
func TestReconcile_NotLeadingChangesNothing(t *testing.T) {
	var refuse atomic.Bool
	leading := func(context.Context) error {
		if refuse.Load() {
			return controller.ErrNotLeader
		}
		return nil
	}
	key := controller.ObjectKey{Name: "workers-dc1"}

	t.Run("create", func(t *testing.T) {
		refuse.Store(true)
		e := newEnv(t, "")
		e.r.cfg.Leading = leading
		e.putGroup(2, nil)
		_, err := e.r.Reconcile(context.Background(), key)
		if n := len(e.instances()); n != 0 {
			t.Fatalf("an operator that does not lead created %d instances", n)
		}
		if !errors.Is(err, controller.ErrNotLeader) {
			t.Fatalf("error %v, want ErrNotLeader", err)
		}
		if st := e.status(); len(st) != 0 {
			t.Fatalf("an operator that does not lead wrote the status: %+v", st)
		}
		if e.hasEvent("CreateFailed") {
			t.Fatal("an operator that does not lead wrote an event")
		}
		refuse.Store(false)
		e.reconcile()
		if n := len(e.instances()); n != 2 {
			t.Fatalf("instances of the leader: %d", n)
		}
	})

	t.Run("scale down", func(t *testing.T) {
		refuse.Store(false)
		e, insts := grown(t, 2, nil)
		e.r.cfg.Leading = leading
		for _, inst := range insts {
			e.nodes.setDetail("node-"+inst.Name, NodeDetail{Ready: true, Eligible: true, Allocs: allocs("web", 1)})
		}
		e.putGroup(1, nil)
		refuse.Store(true)
		_, err := e.r.Reconcile(context.Background(), key)
		if len(e.nodes.drains) != 0 || len(e.instances()) != 2 {
			t.Fatalf("an operator that does not lead drained %v, instances %d", e.nodes.drains, len(e.instances()))
		}
		if !errors.Is(err, controller.ErrNotLeader) {
			t.Fatalf("error %v, want ErrNotLeader", err)
		}
		if removalOf(e.status()) != nil {
			t.Fatalf("an operator that does not lead wrote a removal: %+v", e.status())
		}
		refuse.Store(false)
		e.reconcile()
		if len(e.nodes.drains) != 1 {
			t.Fatalf("drains of the leader: %v", e.nodes.drains)
		}
	})
}

func TestReconcile_Token(t *testing.T) {
	e := newEnv(t, "s3cret")
	e.registerProvider(e.now, "nodescaler/mock/token")
	e.putGroup(1, nil)

	// The token Variable is missing.
	e.reconcile()
	if c := conditionOf(e.status(), CondProviderAvailable); c["reason"] != "InvalidProvider" {
		t.Fatalf("condition: %+v", c)
	}
	e.backend.PutVariable(&api.Variable{Namespace: "norca-system", Path: "nodescaler/mock/token", Items: map[string]string{"token": "s3cret"}})
	e.reconcile()
	if n := len(e.instances()); n != 1 {
		t.Fatalf("instances: %d, status %+v", n, e.status())
	}
}

func TestReconcile_LeavesAlone(t *testing.T) {
	e := newEnv(t, "")
	e.putGroup(2, map[string]any{"enabled": false})
	e.reconcile()
	e.putGroup(2, map[string]any{"provider": "", "engine": "external"})
	e.reconcile()
	if n := len(e.instances()); n != 0 {
		t.Fatalf("instances: %d", n)
	}
	if st := e.status(); len(st) != 0 {
		t.Fatalf("status written: %+v", st)
	}
}
