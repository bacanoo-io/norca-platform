// SPDX-FileCopyrightText: 2026 Norca contributors
// SPDX-License-Identifier: MPL-2.0

package operator

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// choiceCase is a case of testdata/scale_down_choice.json. The simulated operator of the
// tests of the autoscaler (norca, norca/norca/testdata) follows the same table: a change
// goes into both.
type choiceCase struct {
	Name  string
	Nodes []struct {
		Name          string
		Allocs        int
		Protected     bool
		Irreplaceable bool
		Down          bool
		Stuck         bool // the servers find no other place for its work
	}
	// List names the nodes that the autoscaler lets go, nil without a list. Off is
	// how far the scale of the list is from the wanted one, Minutes its age.
	List    []string
	Off     int
	Minutes int
	Chosen  string // "" when none may go
}

func readChoiceCases(t *testing.T) []choiceCase {
	t.Helper()
	raw, err := os.ReadFile("testdata/scale_down_choice.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []choiceCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	return cases
}

// letGo writes the nodes that the autoscaler lets go for a scale into the status.
func (e *env) letGo(replicas int, at time.Time, ids ...string) {
	e.t.Helper()
	nodes := []any{}
	for _, id := range ids {
		nodes = append(nodes, map[string]any{"id": id, "name": strings.TrimPrefix(id, "node-")})
	}
	obj := e.backend.GetObject(NodeGroupKind, "", "workers-dc1")
	status := normalize(obj.Status)
	status["scaleDownNodes"] = map[string]any{
		"replicas": float64(replicas), "time": at.UTC().Format(time.RFC3339), "nodes": nodes,
	}
	if _, err := e.backend.UpdateObjectStatus(e.t.Context(), NodeGroupKind, "", obj.Name, status, obj.ModifyIndex); err != nil {
		e.t.Fatal(err)
	}
}

func TestScaleDown_Choice(t *testing.T) {
	for _, tc := range readChoiceCases(t) {
		t.Run(tc.Name, func(t *testing.T) {
			e, insts := grown(t, len(tc.Nodes), nil)
			ids := map[string]string{}
			e.nodes.irreplaceable = map[string]bool{"stays": true}
			e.nodes.plans, e.nodes.noPlace = true, map[string]bool{"stuck": true}
			for i, n := range tc.Nodes {
				id := "node-" + insts[i].Name
				ids[n.Name] = id
				d := NodeDetail{Ready: !n.Down, Eligible: true, Allocs: allocs("web", n.Allocs)}
				if n.Protected {
					d.Meta = map[string]string{MetaProtect: "true"}
				}
				if n.Irreplaceable {
					d.Allocs = allocs("stays", n.Allocs)
				}
				if n.Stuck {
					d.Allocs = allocs("stuck", n.Allocs)
				}
				if n.Down {
					e.nodes.down(id)
				}
				e.nodes.setDetail(id, d)
			}
			if tc.List != nil {
				list := []string{}
				for _, name := range tc.List {
					list = append(list, ids[name])
				}
				e.letGo(len(tc.Nodes)-1+tc.Off, e.now.Add(-time.Duration(tc.Minutes)*time.Minute), list...)
			}
			e.putGroup(len(tc.Nodes)-1, nil)
			e.reconcile()

			var want []string
			if tc.Chosen != "" {
				want = []string{ids[tc.Chosen]}
			}
			if !slices.Equal(e.nodes.drains, want) {
				t.Fatalf("drains %v, want %v", e.nodes.drains, want)
			}
			c := conditionOf(e.status(), CondScaleDownBlocked)
			if blocked := c["status"] == "True"; blocked != (tc.Chosen == "") {
				t.Fatalf("ScaleDownBlocked: %+v", c)
			}
		})
	}
}

// The autoscaler sends a list only to an operator that says that it follows it.
func TestScaleDown_SaysThatItFollowsTheList(t *testing.T) {
	e, _ := grown(t, 1, nil)
	list, _ := e.status()["supports"].([]any)
	if !slices.Contains(list, any("scaleDownNodes")) {
		t.Fatalf("supports: %v", e.status()["supports"])
	}
}

// A selector of empty nodes needs no list: the work of such a node is none.
func TestScaleDown_EmptySelectorIgnoresTheList(t *testing.T) {
	extra := map[string]any{"policy": map[string]any{"scale_down": map[string]any{"selector": "empty"}}}
	e, insts := grown(t, 2, extra)
	e.nodes.setDetail("node-"+insts[1].Name, NodeDetail{Ready: true, Eligible: true, Allocs: allocs("web", 1)})
	e.letGo(1, e.now, "node-"+insts[1].Name)
	e.putGroup(1, extra)
	e.reconcile()
	if got := e.nodes.madeIneligible(); !slices.Equal(got, []string{"node-" + insts[0].Name}) {
		t.Fatalf("ineligible: %v", got)
	}
}

// A node on which nothing runs has work all the same when an allocation failed there and
// waits for its reschedule delay. The servers say so. Without another place for it the
// node stays, and the next empty one goes.
func TestScaleDown_EmptySelectorAsksForWaitingWork(t *testing.T) {
	extra := map[string]any{"policy": map[string]any{"scale_down": map[string]any{"selector": "empty"}}}
	for _, tc := range []struct {
		name    string
		noPlace bool
		others  bool // the other nodes are empty too
		chosen  int  // -1 when none may go
	}{
		{name: "no other place", noPlace: true, others: true, chosen: 1},
		{name: "no other place, the others work", noPlace: true, chosen: -1},
		{name: "another place", others: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, insts := grown(t, 3, extra)
			id := func(i int) string { return "node-" + insts[i].Name }
			e.nodes.plans, e.nodes.noPlace = true, map[string]bool{"web": tc.noPlace}
			e.nodes.waiting = map[string][]NodeAlloc{id(0): allocs("web", 1)}
			if !tc.others {
				for i := 1; i < 3; i++ {
					e.nodes.setDetail(id(i), NodeDetail{Ready: true, Eligible: true, Allocs: allocs("db", 1)})
				}
			}
			e.putGroup(2, extra)
			e.reconcile()
			m := removalOf(e.status())
			if tc.chosen < 0 {
				e.blockedWith(CondScaleDownBlocked, id(0)[len("node-"):], "web-a")
				if m != nil || !e.eligible(id(0)) {
					t.Fatalf("removal: %+v", m)
				}
				return
			}
			if m == nil || m["node"] != id(tc.chosen) {
				t.Fatalf("removal: %+v, want %s", m, id(tc.chosen))
			}
		})
	}
}
