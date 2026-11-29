// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
)

func TestRegisteredDomain(t *testing.T) {
	for _, tc := range []struct {
		name, want string
	}{
		{"example.com", "example.com"},
		{"a.b.example.com", "example.com"},
		{"shop.example.co.uk", "example.co.uk"},
		{"Example.COM.", "example.com"},
		{"site.github.io", "github.io"},
		{"a.b.example.internal", "example.internal"},
	} {
		got, err := registeredDomain(tc.name)
		if err != nil || got != tc.want {
			t.Errorf("registeredDomain(%q) = %q, %v; want %q", tc.name, got, err, tc.want)
		}
	}
	for _, name := range []string{"com", "co.uk", ""} {
		if got, err := registeredDomain(name); err == nil {
			t.Errorf("registeredDomain(%q) = %q, want an error", name, got)
		}
	}
}

var (
	claimArrived = metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	claimNow     = metav1.NewTime(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC))
)

func claim(name, project string) dnsv1alpha1.ZoneClaimEntry {
	return dnsv1alpha1.ZoneClaimEntry{
		Name:    name,
		Project: &dnsv1alpha1.ZoneClaimProject{Name: project},
		Zone:    &dnsv1alpha1.ZoneClaimZone{Cluster: project, Namespace: "default", Name: name, UID: project + "/" + name},
		Since:   claimArrived,
	}
}

func seeded(name string) dnsv1alpha1.ZoneClaimEntry {
	return dnsv1alpha1.ZoneClaimEntry{Name: name, OperatorSeeded: true, Since: claimArrived}
}

func preexisting(e dnsv1alpha1.ZoneClaimEntry) dnsv1alpha1.ZoneClaimEntry {
	e.PreexistingOverlap = true
	return e
}

func zoneless(e dnsv1alpha1.ZoneClaimEntry) dnsv1alpha1.ZoneClaimEntry {
	e.Zone = nil
	return e
}

type claimOutcome struct {
	state     dnsv1alpha1.ZoneClaimState
	reason    dnsv1alpha1.ZoneClaimReason
	blockedBy string
}

var (
	active   = claimOutcome{state: dnsv1alpha1.ZoneClaimActive}
	reserved = claimOutcome{state: dnsv1alpha1.ZoneClaimReserved}
)

func contestedBy(reason dnsv1alpha1.ZoneClaimReason, blockedBy string) claimOutcome {
	return claimOutcome{state: dnsv1alpha1.ZoneClaimContested, reason: reason, blockedBy: blockedBy}
}

func TestEvaluateZoneClaims(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []dnsv1alpha1.ZoneClaimEntry
		want    []claimOutcome
	}{
		{
			name:    "first project keeps the name",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), claim("example.com", "p2")},
			want:    []claimOutcome{active, contestedBy(dnsv1alpha1.ZoneClaimClaimedByAnotherProject, "example.com")},
		},
		{
			name:    "child from another project waits behind the parent",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), claim("shop.example.com", "p2")},
			want:    []claimOutcome{active, contestedBy(dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, "example.com")},
		},
		{
			name:    "parent from another project waits behind the child",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("shop.example.com", "p1"), claim("example.com", "p2")},
			want:    []claimOutcome{active, contestedBy(dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject, "shop.example.com")},
		},
		{
			name:    "a label suffix is not a subdomain",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), claim("notexample.com", "p2")},
			want:    []claimOutcome{active, active},
		},
		{
			name:    "one project serves several levels",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), claim("a.shop.example.com", "p1"), claim("shop.example.com", "p1")},
			want:    []claimOutcome{active, active, active},
		},
		{
			name:    "a second zone for the same name in one project",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), claim("example.com", "p1")},
			want:    []claimOutcome{active, contestedBy(dnsv1alpha1.ZoneClaimDuplicateZoneInProject, "")},
		},
		{
			name: "only an active entry makes a duplicate",
			entries: []dnsv1alpha1.ZoneClaimEntry{
				claim("example.com", "p1"), claim("example.com", "p2"), claim("example.com", "p2"),
			},
			want: []claimOutcome{
				active,
				contestedBy(dnsv1alpha1.ZoneClaimClaimedByAnotherProject, "example.com"),
				contestedBy(dnsv1alpha1.ZoneClaimClaimedByAnotherProject, "example.com"),
			},
		},
		{
			name:    "the earliest blocker is named",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("shop.example.com", "p1"), claim("example.com", "p2"), claim("a.shop.example.com", "p3")},
			want: []claimOutcome{
				active,
				contestedBy(dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject, "shop.example.com"),
				contestedBy(dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, "shop.example.com"),
			},
		},
		{
			name:    "a contested entry blocks nothing",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("shop.example.com", "p1"), claim("example.com", "p2"), claim("other.example.com", "p3")},
			want:    []claimOutcome{active, contestedBy(dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject, "shop.example.com"), active},
		},
		{
			name:    "the queue advances when the blocker is gone",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p2"), claim("example.com", "p3")},
			want:    []claimOutcome{active, contestedBy(dnsv1alpha1.ZoneClaimClaimedByAnotherProject, "example.com")},
		},
		{
			name:    "preexisting overlaps keep serving",
			entries: []dnsv1alpha1.ZoneClaimEntry{preexisting(claim("example.com", "p1")), preexisting(claim("shop.example.com", "p2"))},
			want:    []claimOutcome{active, active},
		},
		{
			name:    "a preexisting entry still blocks a new one",
			entries: []dnsv1alpha1.ZoneClaimEntry{preexisting(claim("example.com", "p1")), preexisting(claim("shop.example.com", "p2")), claim("a.shop.example.com", "p3")},
			want:    []claimOutcome{active, active, contestedBy(dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, "example.com")},
		},
		{
			name: "a preexisting pair skips to the next blocker",
			entries: []dnsv1alpha1.ZoneClaimEntry{
				preexisting(claim("a.example.com", "p1")), claim("b.example.com", "p3"), preexisting(claim("example.com", "p2")),
			},
			want: []claimOutcome{active, active, contestedBy(dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject, "b.example.com")},
		},
		{
			name:    "a seeded entry is reserved and blocks every project",
			entries: []dnsv1alpha1.ZoneClaimEntry{seeded("example.com"), claim("ns1.example.com", "p1")},
			want:    []claimOutcome{reserved, contestedBy(dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, "example.com")},
		},
		{
			name:    "a seeded entry is reserved even behind another project",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), seeded("example.com"), claim("example.com", "p1")},
			want:    []claimOutcome{active, reserved, contestedBy(dnsv1alpha1.ZoneClaimDuplicateZoneInProject, "")},
		},
		{
			name:    "a preexisting child under a seeded name keeps serving",
			entries: []dnsv1alpha1.ZoneClaimEntry{preexisting(seeded("example.com")), preexisting(claim("acme.example.com", "p1")), claim("ns1.example.com", "p2")},
			want:    []claimOutcome{reserved, active, contestedBy(dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, "example.com")},
		},
		{
			name:    "an entry without a zone is reserved and still blocks",
			entries: []dnsv1alpha1.ZoneClaimEntry{zoneless(claim("example.com", "p1")), claim("example.com", "p2"), claim("example.com", "p1")},
			want:    []claimOutcome{reserved, contestedBy(dnsv1alpha1.ZoneClaimClaimedByAnotherProject, "example.com"), active},
		},
		{
			name:    "a blocked entry without a zone stays contested",
			entries: []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), zoneless(claim("shop.example.com", "p2"))},
			want:    []claimOutcome{active, contestedBy(dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, "example.com")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := evaluateZoneClaims(tc.entries, claimNow)
			if len(got) != len(tc.want) {
				t.Fatalf("got %d entries, want %d", len(got), len(tc.want))
			}
			for i, w := range tc.want {
				g := claimOutcome{state: got[i].State, reason: got[i].Reason, blockedBy: got[i].BlockedBy}
				if g != w {
					t.Errorf("entry %d (%s) = %+v, want %+v", i, got[i].Name, g, w)
				}
				if got[i].Name != tc.entries[i].Name {
					t.Errorf("entry %d is %s, want %s: evaluation reordered entries", i, got[i].Name, tc.entries[i].Name)
				}
				requireValidZoneClaim(t, got[i])
			}
		})
	}
}

func TestEvaluateZoneClaimsIsRepeatable(t *testing.T) {
	entries := []dnsv1alpha1.ZoneClaimEntry{claim("example.com", "p1"), claim("shop.example.com", "p2"), seeded("other.example.com")}
	input := make([]dnsv1alpha1.ZoneClaimEntry, len(entries))
	for i := range entries {
		entries[i].DeepCopyInto(&input[i])
	}
	first := evaluateZoneClaims(input, claimNow)
	if !equality.Semantic.DeepEqual(input, entries) {
		t.Fatal("evaluation mutated its input")
	}
	if again := evaluateZoneClaims(first, metav1.NewTime(claimNow.Add(time.Hour))); !equality.Semantic.DeepEqual(again, first) {
		t.Fatalf("a second evaluation changed the result:\ngot  %+v\nwant %+v", again, first)
	}
}

func TestEvaluateZoneClaimsAppendNeverChangesEarlierEntries(t *testing.T) {
	pool := []dnsv1alpha1.ZoneClaimEntry{
		claim("example.com", "p1"),
		claim("example.com", "p2"),
		claim("shop.example.com", "p1"),
		claim("shop.example.com", "p2"),
		claim("a.shop.example.com", "p3"),
		preexisting(claim("example.com", "p1")),
		preexisting(claim("shop.example.com", "p2")),
		zoneless(claim("shop.example.com", "p3")),
		seeded("example.com"),
		preexisting(seeded("shop.example.com")),
	}
	var walk func(prefix []dnsv1alpha1.ZoneClaimEntry)
	walk = func(prefix []dnsv1alpha1.ZoneClaimEntry) {
		before := evaluateZoneClaims(prefix, claimNow)
		for _, next := range pool {
			after := evaluateZoneClaims(append(prefix[:len(prefix):len(prefix)], next), claimNow)
			for i := range before {
				b := claimOutcome{state: before[i].State, reason: before[i].Reason, blockedBy: before[i].BlockedBy}
				a := claimOutcome{state: after[i].State, reason: after[i].Reason, blockedBy: after[i].BlockedBy}
				if a != b {
					t.Fatalf("appending %s to %d entries changed entry %d (%s) from %+v to %+v", next.Name, len(prefix), i, prefix[i].Name, b, a)
				}
			}
			requireValidZoneClaim(t, after[len(after)-1])
			if len(prefix) < 3 {
				walk(append(prefix[:len(prefix):len(prefix)], next))
			}
		}
	}
	walk(nil)
}

func TestEvaluateZoneClaimsStampsSinceOnStateChange(t *testing.T) {
	incumbent := claim("example.com", "p1")
	incumbent.State = dnsv1alpha1.ZoneClaimActive
	waiting := claim("example.com", "p2")
	waiting.State = dnsv1alpha1.ZoneClaimContested
	got := evaluateZoneClaims([]dnsv1alpha1.ZoneClaimEntry{incumbent, waiting}, claimNow)
	if !got[0].Since.Equal(&claimArrived) {
		t.Errorf("unchanged entry since = %v, want %v", got[0].Since, claimArrived)
	}
	if !got[1].Since.Equal(&claimArrived) {
		t.Errorf("still-contested entry since = %v, want %v", got[1].Since, claimArrived)
	}

	got = evaluateZoneClaims([]dnsv1alpha1.ZoneClaimEntry{waiting}, claimNow)
	if got[0].State != dnsv1alpha1.ZoneClaimActive || !got[0].Since.Equal(&claimNow) {
		t.Errorf("admitted entry = %s since %v, want Active since %v", got[0].State, got[0].Since, claimNow)
	}
}

// requireValidZoneClaim mirrors the ZoneClaimEntry CEL rules, so an outcome
// the API server would refuse fails here first.
func requireValidZoneClaim(t *testing.T, e dnsv1alpha1.ZoneClaimEntry) {
	t.Helper()
	another := e.Reason == dnsv1alpha1.ZoneClaimClaimedByAnotherProject ||
		e.Reason == dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject ||
		e.Reason == dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject
	switch {
	case (e.Project != nil) == e.OperatorSeeded:
		t.Errorf("%s: project is set exactly when the entry is not operator-seeded", e.Name)
	case e.OperatorSeeded && e.State != dnsv1alpha1.ZoneClaimReserved:
		t.Errorf("%s: an operator-seeded entry is always Reserved", e.Name)
	case e.State == dnsv1alpha1.ZoneClaimActive && e.Zone == nil:
		t.Errorf("%s: an Active entry has a zone", e.Name)
	case e.State == dnsv1alpha1.ZoneClaimReserved && e.Zone != nil:
		t.Errorf("%s: a Reserved entry has no zone", e.Name)
	case (e.Reason != "") != (e.State == dnsv1alpha1.ZoneClaimContested):
		t.Errorf("%s: reason is set exactly when the entry is Contested", e.Name)
	case (e.BlockedBy != "") != another:
		t.Errorf("%s: blockedBy is set exactly when another project's entry blocks this one", e.Name)
	}
}
