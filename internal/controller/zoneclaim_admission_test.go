// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
)

const claimTestNS = "accounting"

func claimTestZone(cluster, name, domain string) dnsv1alpha1.ZoneClaimEntry {
	z := &dnsv1alpha1.DNSZone{}
	z.Namespace = "default"
	z.Name = name
	z.UID = types.UID(cluster + "-" + name)
	z.Spec.DomainName = domain
	return zoneClaimFor(cluster, z)
}

func newClaimTestClaims(t *testing.T, gone map[string]bool, objs ...client.Object) (*ZoneClaims, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := dnsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &ZoneClaims{
		Reader:     cl,
		Writer:     cl,
		Namespace:  claimTestNS,
		MaxEntries: 256,
		Accounting: cl,
		ZoneGone: func(_ context.Context, e dnsv1alpha1.ZoneClaimEntry) (bool, error) {
			return gone[e.Zone.UID], nil
		},
		now: func() metav1.Time { return claimNow },
	}, cl
}

func claimSetEntries(t *testing.T, cl client.Client, name string) []dnsv1alpha1.ZoneClaimEntry {
	t.Helper()
	var set dnsv1alpha1.ZoneClaimSet
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: claimTestNS, Name: name}, &set); err != nil {
		t.Fatal(err)
	}
	return set.Spec.Entries
}

func TestAdmitRefusesAChildOfAnotherProjectsZone(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil)
	ctx := context.Background()
	parent := claimTestZone("p1", "parent", "example.com")
	child := claimTestZone("p2", "child", "Shop.Example.com.")

	got, _, err := z.Admit(ctx, parent)
	if err != nil || got.State != dnsv1alpha1.ZoneClaimActive {
		t.Fatalf("parent = %s, %v; want Active", got.State, err)
	}
	got, blocker, err := z.Admit(ctx, child)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != dnsv1alpha1.ZoneClaimContested || got.Reason != dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject || got.BlockedBy != "example.com" {
		t.Fatalf("child = %+v, want Contested by example.com", got)
	}
	if blocker == nil || blocker.Zone.UID != parent.Zone.UID {
		t.Fatalf("blocker = %+v, want the parent's entry", blocker)
	}
	if want := "example.com, a parent of shop.example.com, is claimed by another project."; zoneClaimMessage(got, blocker) != want {
		t.Errorf("message = %q, want %q", zoneClaimMessage(got, blocker), want)
	}

	if again, _, err := z.Admit(ctx, child); err != nil || again.State != dnsv1alpha1.ZoneClaimContested {
		t.Fatalf("re-admitting the child = %s, %v", again.State, err)
	}
	if n := len(claimSetEntries(t, cl, "example.com")); n != 2 {
		t.Fatalf("set has %d entries after re-admission, want 2", n)
	}
}

func TestAdmitLetsOneProjectServeSeveralLevels(t *testing.T) {
	z, _ := newClaimTestClaims(t, nil)
	for _, c := range []dnsv1alpha1.ZoneClaimEntry{
		claimTestZone("p1", "apex", "example.com"),
		claimTestZone("p1", "shop", "shop.example.com"),
	} {
		if got, _, err := z.Admit(context.Background(), c); err != nil || got.State != dnsv1alpha1.ZoneClaimActive {
			t.Fatalf("%s = %s, %v; want Active", c.Name, got.State, err)
		}
	}
}

func TestAdmitDropsTheClaimOfAZoneThatNoLongerExists(t *testing.T) {
	stale := claimTestZone("p1", "parent", "example.com")
	z, cl := newClaimTestClaims(t, map[string]bool{stale.Zone.UID: true})
	ctx := context.Background()
	if _, _, err := z.Admit(ctx, stale); err != nil {
		t.Fatal(err)
	}
	got, _, err := z.Admit(ctx, claimTestZone("p2", "child", "shop.example.com"))
	if err != nil || got.State != dnsv1alpha1.ZoneClaimActive {
		t.Fatalf("child = %+v, %v; want Active once the stale parent is dropped", got, err)
	}
	if entries := claimSetEntries(t, cl, "example.com"); len(entries) != 1 || entries[0].Name != "shop.example.com" {
		t.Fatalf("entries = %+v, want only the child", entries)
	}
}

func TestAdmitKeepsTheClaimOfAZoneThatStillExists(t *testing.T) {
	z, cl := newClaimTestClaims(t, map[string]bool{})
	ctx := context.Background()
	if _, _, err := z.Admit(ctx, claimTestZone("p1", "parent", "example.com")); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := z.Admit(ctx, claimTestZone("p2", "child", "shop.example.com")); got.State != dnsv1alpha1.ZoneClaimContested {
		t.Fatalf("child = %s, want Contested", got.State)
	}
	if n := len(claimSetEntries(t, cl, "example.com")); n != 2 {
		t.Fatalf("set has %d entries, want 2", n)
	}
}

func TestAdmitBindsAnImportedEntryAndRecordsItsUID(t *testing.T) {
	zone := claimTestZone("p1", "apex", "example.com")
	imported := zone
	importedZone := *zone.Zone
	importedZone.UID = ""
	imported.Zone = &importedZone
	imported.State = dnsv1alpha1.ZoneClaimActive
	imported.Since = claimArrived
	set := &dnsv1alpha1.ZoneClaimSet{}
	set.Namespace = claimTestNS
	set.Name = "example.com"
	set.Spec.Entries = []dnsv1alpha1.ZoneClaimEntry{imported}
	z, cl := newClaimTestClaims(t, nil, set)

	if got, _, err := z.Admit(context.Background(), zone); err != nil || got.State != dnsv1alpha1.ZoneClaimActive {
		t.Fatalf("admit = %s, %v; want Active", got.State, err)
	}
	entries := claimSetEntries(t, cl, "example.com")
	if len(entries) != 1 || entries[0].Zone.UID != zone.Zone.UID {
		t.Fatalf("entries = %+v, want the imported entry bound to UID %s", entries, zone.Zone.UID)
	}
}

func TestAdmitRefusesAPublicSuffix(t *testing.T) {
	z, _ := newClaimTestClaims(t, nil)
	if _, _, err := z.Admit(context.Background(), claimTestZone("p1", "suffix", "co.uk")); !errors.Is(err, errInvalidDomain) {
		t.Fatalf("err = %v, want errInvalidDomain", err)
	}
}

func TestAdmitRefusesAnEntryPastTheCap(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil)
	z.MaxEntries = 1
	ctx := context.Background()
	if _, _, err := z.Admit(ctx, claimTestZone("p1", "apex", "example.com")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := z.Admit(ctx, claimTestZone("p2", "shop", "shop.example.com")); !errors.Is(err, errClaimSetFull) {
		t.Fatalf("err = %v, want errClaimSetFull", err)
	}
	if _, _, err := z.Admit(ctx, claimTestZone("p1", "apex", "example.com")); err != nil {
		t.Fatalf("re-admitting a recorded zone at the cap: %v", err)
	}
	if n := len(claimSetEntries(t, cl, "example.com")); n != 1 {
		t.Fatalf("set has %d entries, want 1", n)
	}
}

func TestReleaseAdmitsTheNextWaitingZone(t *testing.T) {
	z, cl := newClaimTestClaims(t, nil)
	ctx := context.Background()
	parent := claimTestZone("p1", "parent", "example.com")
	child := claimTestZone("p2", "child", "shop.example.com")
	for _, c := range []dnsv1alpha1.ZoneClaimEntry{parent, child} {
		if _, _, err := z.Admit(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	if err := z.Release(ctx, parent); err != nil {
		t.Fatal(err)
	}
	entries := claimSetEntries(t, cl, "example.com")
	if len(entries) != 1 || entries[0].Name != "shop.example.com" || entries[0].State != dnsv1alpha1.ZoneClaimActive {
		t.Fatalf("entries = %+v, want the child Active alone", entries)
	}
	if err := z.Release(ctx, claimTestZone("p3", "absent", "other.example.org")); err != nil {
		t.Fatalf("releasing a zone with no claim set: %v", err)
	}
}

func TestZoneClaimMessages(t *testing.T) {
	contested := func(reason dnsv1alpha1.ZoneClaimReason, blockedBy string) dnsv1alpha1.ZoneClaimEntry {
		return dnsv1alpha1.ZoneClaimEntry{Name: "shop.example.com", State: dnsv1alpha1.ZoneClaimContested, Reason: reason, BlockedBy: blockedBy}
	}
	duplicate := claimTestZone("p1", "first", "shop.example.com")
	for _, tc := range []struct {
		entry   dnsv1alpha1.ZoneClaimEntry
		blocker *dnsv1alpha1.ZoneClaimEntry
		want    string
	}{
		{contested(dnsv1alpha1.ZoneClaimClaimedByAnotherProject, "shop.example.com"), nil, "shop.example.com is claimed by another project."},
		{contested(dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, "example.com"), nil, "example.com, a parent of shop.example.com, is claimed by another project."},
		{contested(dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject, "a.shop.example.com"), nil, "a.shop.example.com, under shop.example.com, is claimed by another project."},
		{contested(dnsv1alpha1.ZoneClaimDuplicateZoneInProject, ""), &duplicate, "Zone default/first in this project already serves shop.example.com."},
	} {
		if got := zoneClaimMessage(tc.entry, tc.blocker); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.entry.Reason, got, tc.want)
		}
	}
}

// TestConcurrentAdmissionAtAPIServer admits a parent and a child from two
// projects at the same moment, many times, against a real API server.
func TestConcurrentAdmissionAtAPIServer(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to admit zones concurrently against the API server")
	}
	environment := &envtest.Environment{
		BinaryAssetsDirectory: assets,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd-authoritative"), filepath.Join("..", "..", "config", "crd", "bases", "dns.networking.miloapis.com_dnszones.yaml")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := environment.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := environment.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := dnsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: claimTestNS}}); err != nil {
		t.Fatal(err)
	}
	z := &ZoneClaims{
		Reader:     cl,
		Writer:     cl,
		Namespace:  claimTestNS,
		MaxEntries: 256,
		Accounting: cl,
		ZoneGone:   func(context.Context, dnsv1alpha1.ZoneClaimEntry) (bool, error) { return false, nil },
	}

	for round := range 20 {
		domain := "example" + string(rune('a'+round)) + ".com"
		claims := []dnsv1alpha1.ZoneClaimEntry{
			claimTestZone("p1", "parent", domain),
			claimTestZone("p2", "child", "shop."+domain),
		}
		results := make([]dnsv1alpha1.ZoneClaimEntry, len(claims))
		errs := make([]error, len(claims))
		var start, done sync.WaitGroup
		start.Add(1)
		for i := range claims {
			done.Add(1)
			go func() {
				defer done.Done()
				start.Wait()
				results[i], _, errs[i] = z.Admit(ctx, claims[i])
			}()
		}
		start.Done()
		done.Wait()
		active := 0
		for i := range claims {
			if errs[i] != nil {
				t.Fatalf("round %d: admitting %s: %v", round, claims[i].Name, errs[i])
			}
			if results[i].State == dnsv1alpha1.ZoneClaimActive {
				active++
			}
		}
		if active != 1 {
			t.Fatalf("round %d: %d of the parent and child are Active, want exactly 1: %+v", round, active, results)
		}
		if entries := claimSetEntries(t, cl, domain); len(entries) != 2 {
			t.Fatalf("round %d: set has %d entries, want 2", round, len(entries))
		}
	}
}
