// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
	"go.miloapis.com/dns/internal/downstreamclient"
)

func accountingRecord(domain, owner string, age time.Duration) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         claimTestNS,
			Name:              domain,
			CreationTimestamp: metav1.NewTime(claimArrived.Add(-age)),
		},
		Data: map[string]string{"owner": owner},
	}
}

func authoritativeZone(owner, domain string) []client.Object {
	parts := strings.Split(owner, "/")
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "ns-" + parts[0] + "-" + parts[1] + "-" + parts[2],
		Annotations: map[string]string{
			downstreamclient.UpstreamOwnerClusterNameAnnotation: "cluster-" + parts[0],
			downstreamclient.UpstreamOwnerNamespaceAnnotation:   parts[1],
		},
	}}
	return []client.Object{ns, &dnsv1alpha1.DNSZone{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: parts[2]},
		Spec:       dnsv1alpha1.DNSZoneSpec{DomainName: domain},
	}}
}

func platformZone(name, domain string) *dnsv1alpha1.DNSZone {
	return &dnsv1alpha1.DNSZone{
		ObjectMeta: metav1.ObjectMeta{Namespace: "platform", Name: name},
		Spec:       dnsv1alpha1.DNSZoneSpec{DomainName: domain},
	}
}

func objects(groups ...any) []client.Object {
	var out []client.Object
	for _, g := range groups {
		switch o := g.(type) {
		case client.Object:
			out = append(out, o)
		case []client.Object:
			out = append(out, o...)
		}
	}
	return out
}

func admitClaim(t *testing.T, z *ZoneClaims, c dnsv1alpha1.ZoneClaimEntry) dnsv1alpha1.ZoneClaimEntry {
	t.Helper()
	got, _, err := z.Admit(context.Background(), c)
	if err != nil {
		t.Fatalf("admit %s: %v", c.Name, err)
	}
	return got
}

func TestImportKeepsAServingParentAndChildFromTwoProjectsActive(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil, objects(
		accountingRecord("example.com", "p1/default/parent", 2*time.Hour),
		accountingRecord("shop.example.com", "p2/default/child", time.Hour),
		authoritativeZone("p1/default/parent", "example.com"),
		authoritativeZone("p2/default/child", "shop.example.com"),
	)...)
	parent := claimTestZone("p1", "parent", "example.com")
	child := claimTestZone("p2", "child", "shop.example.com")

	for _, c := range []dnsv1alpha1.ZoneClaimEntry{child, parent} {
		got := admitClaim(t, z, c)
		if got.State != dnsv1alpha1.ZoneClaimActive || !got.PreexistingOverlap {
			t.Fatalf("%s = %+v, want Active with preexistingOverlap", c.Name, got)
		}
	}
	for _, e := range claimSetEntries(t, cl, "example.com") {
		if e.Zone == nil || e.Zone.UID == "" {
			t.Errorf("%s has no zone UID after its zone bound it: %+v", e.Name, e.Zone)
		}
	}
	if got := testutil.ToFloat64(zoneClaimPreexistingOverlap.WithLabelValues("example.com")); got != 2 {
		t.Errorf("preexistingOverlap gauge = %v, want 2", got)
	}

	late := admitClaim(t, z, claimTestZone("p3", "late", "a.shop.example.com"))
	if late.State != dnsv1alpha1.ZoneClaimContested || late.PreexistingOverlap {
		t.Fatalf("a new zone under the imported pair = %+v, want Contested", late)
	}
}

func TestImportContestsAPendingChildOfAnotherProject(t *testing.T) {
	z, _ := newClaimTestClaims(t, nil, objects(
		accountingRecord("example.com", "p1/default/parent", time.Hour),
		accountingRecord("shop.example.com", "p2/default/child", 2*time.Hour),
		authoritativeZone("p1/default/parent", "example.com"),
	)...)

	got := admitClaim(t, z, claimTestZone("p2", "child", "shop.example.com"))
	if got.State != dnsv1alpha1.ZoneClaimContested || got.Reason != dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject || got.PreexistingOverlap {
		t.Fatalf("pending child = %+v, want Contested by its parent without preexistingOverlap", got)
	}
	if parent := admitClaim(t, z, claimTestZone("p1", "parent", "example.com")); parent.State != dnsv1alpha1.ZoneClaimActive || parent.PreexistingOverlap {
		t.Fatalf("serving parent = %+v, want Active without preexistingOverlap", parent)
	}
}

func TestImportKeepsAServingChildUnderASeededNameActive(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil, objects(
		accountingRecord("example.com", "reserved", 2*time.Hour),
		accountingRecord("shop.example.com", "p1/default/shop", time.Hour),
		accountingRecord("pending.example.com", "p2/default/pending", 3*time.Hour),
		authoritativeZone("p1/default/shop", "shop.example.com"),
	)...)

	if got := admitClaim(t, z, claimTestZone("p1", "shop", "shop.example.com")); got.State != dnsv1alpha1.ZoneClaimActive {
		t.Fatalf("serving child under a seeded name = %+v, want Active", got)
	}
	for _, c := range []dnsv1alpha1.ZoneClaimEntry{
		claimTestZone("p2", "pending", "pending.example.com"),
		claimTestZone("p2", "blog", "blog.example.com"),
	} {
		if got := admitClaim(t, z, c); got.State != dnsv1alpha1.ZoneClaimContested || got.BlockedBy != "example.com" {
			t.Fatalf("%s under a seeded name = %+v, want Contested by example.com", c.Name, got)
		}
	}
	if seeded := claimSetEntries(t, cl, "example.com")[0]; !seeded.OperatorSeeded || seeded.State != dnsv1alpha1.ZoneClaimReserved {
		t.Fatalf("first entry = %+v, want the seeded entry Reserved", seeded)
	}
}

func TestImportKeepsAnOperatorReservationReserved(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil, accountingRecord("example.com", "", time.Hour))

	got := admitClaim(t, z, claimTestZone("p1", "apex", "example.com"))
	if got.State != dnsv1alpha1.ZoneClaimContested || got.Reason != dnsv1alpha1.ZoneClaimClaimedByAnotherProject {
		t.Fatalf("zone for a reserved name = %+v, want Contested", got)
	}
	entries := claimSetEntries(t, cl, "example.com")
	if len(entries) != 2 || !entries[0].OperatorSeeded || entries[0].State != dnsv1alpha1.ZoneClaimReserved {
		t.Fatalf("entries = %+v, want the seeded entry Reserved ahead of the zone", entries)
	}
}

func TestImportOrdersServingEntriesFirst(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil, objects(
		accountingRecord("old-pending.example.com", "p1/default/old-pending", 3*time.Hour),
		accountingRecord("b.example.com", "p1/default/b", time.Hour),
		accountingRecord("a.example.com", "p1/default/a", time.Hour),
		accountingRecord("older.example.com", "p1/default/older", 2*time.Hour),
		accountingRecord("other.example.org", "p1/default/other", 4*time.Hour),
		authoritativeZone("p1/default/b", "b.example.com"),
		authoritativeZone("p1/default/a", "a.example.com"),
		authoritativeZone("p1/default/older", "older.example.com"),
	)...)
	admitClaim(t, z, claimTestZone("p1", "a", "a.example.com"))

	entries := claimSetEntries(t, cl, "example.com")
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name)
	}
	want := []string{"older.example.com", "a.example.com", "b.example.com", "old-pending.example.com"}
	if len(names) != len(want) {
		t.Fatalf("entries = %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("entries = %v, want %v", names, want)
		}
	}
}

func TestImportRefusesASetTooBigToImportWhole(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil,
		accountingRecord("example.com", "p1/default/apex", time.Hour),
		accountingRecord("shop.example.com", "p2/default/shop", time.Hour),
	)
	z.MaxEntries = 1

	if _, _, err := z.Admit(context.Background(), claimTestZone("p1", "apex", "example.com")); !errors.Is(err, errClaimSetFull) {
		t.Fatalf("err = %v, want errClaimSetFull", err)
	}
	err := cl.Get(context.Background(), client.ObjectKey{Namespace: claimTestNS, Name: "example.com"}, &dnsv1alpha1.ZoneClaimSet{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("claim set after a refused import: %v, want none", err)
	}
}

func TestImportedZoneClaimOwner(t *testing.T) {
	for _, tc := range []struct {
		owner   string
		cluster string
	}{
		{"p1/default/apex", "p1"},
		{"/p1/default/apex", "p1"},
		{"", ""},
		{"reserved", ""},
		{"p1/default", ""},
		{"p1/default/apex/extra", ""},
		{"p1//apex", ""},
		{"//default/apex", ""},
		{"p1/Default/apex", ""},
	} {
		e := importedZoneClaim("example.com", tc.owner)
		switch {
		case tc.cluster == "" && !e.OperatorSeeded:
			t.Errorf("owner %q = %+v, want operatorSeeded", tc.owner, e)
		case tc.cluster != "" && (e.OperatorSeeded || e.Project.Name != tc.cluster || e.Zone.Cluster != tc.cluster || e.Zone.Namespace != "default" || e.Zone.Name != "apex"):
			t.Errorf("owner %q = %+v, want zone %s/default/apex", tc.owner, e, tc.cluster)
		}
	}
}

func TestZonesServingBeforeClaimSetsStillServeAfter(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	claims := h.zones.ZoneClaims
	h.zones.ZoneClaims = nil
	zones := [][2]string{{"p1", "apex"}, {"p2", "sub"}, {"p1", "deep"}}
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.createZone("p1", "deep", "a.sub.example.com")
	for _, z := range zones {
		h.reconcileZone(z[0], z[1])
		if !h.shadowExists(z[0], z[1]) {
			t.Fatalf("%s/%s isn't serving before claim sets are turned on", z[0], z[1])
		}
	}

	h.zones.ZoneClaims = claims
	for _, z := range zones {
		h.admitted(z[0], z[1])
	}
	h.createZone("p2", "late", "b.example.com")
	h.refused("p2", "late")
}

func TestAZoneInASetTooBigToImportKeepsServing(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	claims := h.zones.ZoneClaims
	claims.MaxEntries = 1
	h.zones.ZoneClaims = nil
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.reconcileZone("p1", "apex")
	h.reconcileZone("p2", "sub")

	h.zones.ZoneClaims = claims
	for _, z := range [][2]string{{"p1", "apex"}, {"p2", "sub"}} {
		if res := h.reconcileZone(z[0], z[1]); res.RequeueAfter != zoneClaimRetryInterval {
			t.Errorf("%s/%s requeues after %s, want %s", z[0], z[1], res.RequeueAfter, zoneClaimRetryInterval)
		}
		if !h.shadowExists(z[0], z[1]) {
			t.Errorf("%s/%s lost its shadow when its set was too big to import", z[0], z[1])
		}
		cond := apimeta.FindStatusCondition(h.zone(z[0], z[1]).Status.Conditions, CondAccepted)
		if cond == nil || cond.Reason != ReasonClaimSetFull || !strings.Contains(cond.Message, "zoneClaims.maxEntries") {
			t.Errorf("%s/%s Accepted = %+v, want ClaimSetFull naming zoneClaims.maxEntries", z[0], z[1], cond)
		}
	}
}

func TestImportDoesNotMarkNestedSeededEntries(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil,
		accountingRecord("example.com", "reserved", 2*time.Hour),
		accountingRecord("shop.example.com", "reserved", time.Hour),
	)
	admitClaim(t, z, claimTestZone("p1", "blog", "blog.example.com"))

	for _, e := range claimSetEntries(t, cl, "example.com") {
		if e.PreexistingOverlap {
			t.Errorf("%s = %+v, want no preexistingOverlap between seeded entries", e.Name, e)
		}
	}
}

func TestAZoneThatNeverServedIsRefusedWhenClaimsTurnOn(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	claims := h.zones.ZoneClaims
	h.zones.ZoneClaims = nil
	h.setVerified(false, "p2")
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.reconcileZone("p1", "apex")
	h.reconcileZone("p2", "sub")
	if !h.shadowExists("p1", "apex") || h.shadowExists("p2", "sub") {
		t.Fatal("want only p1/apex serving before claim sets are turned on")
	}
	if err := h.downstream.Get(context.Background(), client.ObjectKey{Namespace: handoffAccountingNS, Name: "sub.example.com"}, &corev1.ConfigMap{}); err != nil {
		t.Fatalf("p2/sub has no accounting record: %v", err)
	}

	h.setVerified(true, "p2")
	h.zones.ZoneClaims = claims
	h.refused("p2", "sub")
	h.admitted("p1", "apex")
}

func TestAZoneServingUnderASeededNameKeepsServingWhenClaimsTurnOn(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	claims := h.zones.ZoneClaims
	h.zones.ZoneClaims = nil
	h.setVerified(false, "p2")
	h.createZone("p1", "a", "a.example.com")
	h.createZone("p2", "c", "c.example.com")
	h.reconcileZone("p1", "a")
	h.reconcileZone("p2", "c")
	seeded := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: handoffAccountingNS, Name: "example.com"},
		Data:       map[string]string{"owner": "reserved"},
	}
	if err := h.downstream.Create(context.Background(), seeded); err != nil {
		t.Fatal(err)
	}
	if !h.shadowExists("p1", "a") {
		t.Fatal("p1/a isn't serving before claim sets are turned on")
	}

	h.setVerified(true, "p2")
	h.zones.ZoneClaims = claims
	h.refused("p2", "c")
	h.admitted("p1", "a")
	h.createZone("p2", "b", "b.example.com")
	h.refused("p2", "b")
}

func TestAStaleRecordForAnotherNameDoesNotAdmitTheZone(t *testing.T) {
	z, _ := newClaimTestClaims(t, nil, objects(
		accountingRecord("a.example.com", "p2/default/owner", 3*time.Hour),
		authoritativeZone("p2/default/owner", "a.example.com"),
		accountingRecord("b.example.com", "/p1/default/main", 2*time.Hour),
		accountingRecord("x.a.example.com", "p1/default/main", time.Hour),
	)...)

	got := admitClaim(t, z, claimTestZone("p1", "main", "x.a.example.com"))
	if got.Name != "x.a.example.com" || got.State != dnsv1alpha1.ZoneClaimContested || got.BlockedBy != "a.example.com" {
		t.Fatalf("zone for x.a.example.com = %+v, want its own entry Contested by a.example.com", got)
	}
}

func TestAStaleRecordForAnotherNameDoesNotRefuseTheZone(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil,
		accountingRecord("shop.example.com", "p2/default/shop", 3*time.Hour),
		accountingRecord("b.shop.example.com", "p1/default/main", 2*time.Hour),
		accountingRecord("x.example.com", "p1/default/main", time.Hour),
	)
	zone := claimTestZone("p1", "main", "x.example.com")

	got := admitClaim(t, z, zone)
	if got.Name != "x.example.com" || got.State != dnsv1alpha1.ZoneClaimActive {
		t.Fatalf("zone for x.example.com = %+v, want its own entry Active", got)
	}
	if err := z.Release(context.Background(), zone); err != nil {
		t.Fatal(err)
	}
	for _, e := range claimSetEntries(t, cl, "example.com") {
		if e.Name == "x.example.com" {
			t.Errorf("release left the zone's entry behind: %+v", e)
		}
	}
}

func TestAStaleRecordOfAZoneNowForAnotherNameDoesNotBlockTheName(t *testing.T) {
	for _, serving := range []bool{false, true} {
		h := newHandoff(t, "p1", "p2")
		ctx := context.Background()
		if err := h.downstream.Create(ctx, accountingRecord("b.example.com", "p1/default/main", time.Hour)); err != nil {
			t.Fatal(err)
		}
		h.createZone("p1", "main", "x.example.com")
		if serving {
			h.admitted("p1", "main")
		}

		got, _, err := h.zones.ZoneClaims.Admit(ctx, claimTestZone("p2", "shop", "b.example.com"))
		if err != nil {
			t.Fatal(err)
		}
		if got.State != dnsv1alpha1.ZoneClaimActive {
			t.Fatalf("serving=%v: zone for b.example.com = %+v, want Active once the stale entry is dropped", serving, got)
		}
		for _, e := range claimSetEntries(t, h.downstream, "example.com") {
			if e.Name == "b.example.com" && e.Project.Name == "p1" {
				t.Errorf("serving=%v: the stale entry is still in the claim set: %+v", serving, e)
			}
		}
	}
}

func TestImportDoesNotLendAPlatformZoneToAProjectsRecord(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil,
		accountingRecord("example.com", "p2/default/apex", time.Hour),
		accountingRecord("shop.example.com", "p1/default/shop", 2*time.Hour),
		platformZone("apex", "example.com"),
	)

	got := admitClaim(t, z, claimTestZone("p2", "apex", "example.com"))
	if got.State != dnsv1alpha1.ZoneClaimContested || got.PreexistingOverlap {
		t.Fatalf("project zone for a platform-served name = %+v, want Contested without preexistingOverlap", got)
	}
	entries := claimSetEntries(t, cl, "example.com")
	if !entries[0].OperatorSeeded || entries[0].Name != "example.com" || entries[0].State != dnsv1alpha1.ZoneClaimReserved {
		t.Fatalf("first entry = %+v, want the platform zone's name seeded and Reserved", entries[0])
	}
	if shop := admitClaim(t, z, claimTestZone("p1", "shop", "shop.example.com")); shop.State != dnsv1alpha1.ZoneClaimContested || shop.BlockedBy != "example.com" {
		t.Fatalf("pending zone under a platform-served name = %+v, want Contested by example.com", shop)
	}
}

func TestImportCountsOnlyTheOwnersShadowAsServing(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil, objects(
		accountingRecord("a.example.com", "p2/default/a", 2*time.Hour),
		authoritativeZone("p1/default/a", "a.example.com"),
		accountingRecord("b.example.com", "p1/default/b", time.Hour),
		authoritativeZone("p1/default/b", "b.example.com"),
	)...)
	admitClaim(t, z, claimTestZone("p1", "b", "b.example.com"))

	entries := claimSetEntries(t, cl, "example.com")
	if len(entries) != 2 || entries[0].Name != "b.example.com" {
		t.Fatalf("entries = %+v, want the zone its owner serves ahead of a record whose name another zone serves", entries)
	}
}

func TestAProjectZoneForAPlatformServedNameIsRefusedWhenClaimsTurnOn(t *testing.T) {
	h := newHandoff(t, "p1")
	ctx := context.Background()
	claims := h.zones.ZoneClaims
	h.zones.ZoneClaims = nil
	if err := h.downstream.Create(ctx, platformZone("apex", "example.com")); err != nil {
		t.Fatal(err)
	}
	h.setVerified(false, "p1")
	h.createZone("p1", "apex", "example.com")
	h.reconcileZone("p1", "apex")
	if h.shadowExists("p1", "apex") {
		t.Fatal("p1/apex serves before claim sets are turned on")
	}

	h.setVerified(true, "p1")
	h.zones.ZoneClaims = claims
	h.refused("p1", "apex")
}

func TestImportSeedsAPlatformZoneInADomainWithNoRecords(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil, platformZone("apex", "example.com"))

	got := admitClaim(t, z, claimTestZone("p2", "apex", "example.com"))
	if got.State != dnsv1alpha1.ZoneClaimContested {
		t.Fatalf("first project zone for a platform-served name = %+v, want Contested", got)
	}
	if entries := claimSetEntries(t, cl, "example.com"); !entries[0].OperatorSeeded || entries[0].Name != "example.com" {
		t.Fatalf("first entry = %+v, want the platform zone's name seeded", entries[0])
	}
}

func TestImportAttributesAShadowInALabelledNamespaceToItsOwner(t *testing.T) {
	objs := authoritativeZone("p1/default/apex", "example.com")
	ns := objs[0].(*corev1.Namespace)
	ns.Labels, ns.Annotations = ns.Annotations, nil
	z, cl := newClaimTestClaims(t, nil, objects(
		accountingRecord("example.com", "p1/default/apex", time.Hour),
		objs,
	)...)

	if got := admitClaim(t, z, claimTestZone("p1", "apex", "example.com")); got.State != dnsv1alpha1.ZoneClaimActive {
		t.Fatalf("zone whose shadow namespace carries labels = %+v, want Active", got)
	}
	for _, e := range claimSetEntries(t, cl, "example.com") {
		if e.OperatorSeeded {
			t.Errorf("a labelled shadow was seeded as a platform zone: %+v", e)
		}
	}
}

func TestAFirstProjectZoneForAPlatformServedNameIsRefused(t *testing.T) {
	h := newHandoff(t, "p1")
	if err := h.downstream.Create(context.Background(), platformZone("apex", "example.com")); err != nil {
		t.Fatal(err)
	}
	h.createZone("p1", "apex", "example.com")
	h.refused("p1", "apex")
}
