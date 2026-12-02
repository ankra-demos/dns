// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
)

const refusalShadowNS = "ns-p1"

type refusalFixture struct {
	r          *DNSZoneReplicator
	upstream   client.Client
	downstream client.Client
	strategy   fakeStrategy
	zone       *dnsv1alpha1.DNSZone
}

func newRefusalFixture(t *testing.T, claims *ZoneClaims, name, domain string) refusalFixture {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := dnsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	zone := &dnsv1alpha1.DNSZone{}
	zone.Namespace = "default"
	zone.Name = name
	zone.UID = types.UID("p1-" + name)
	zone.Spec.DomainName = domain
	shadow := &dnsv1alpha1.DNSZone{}
	shadow.Namespace = refusalShadowNS
	shadow.Name = name
	shadow.Spec.DomainName = domain

	upstream := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&dnsv1alpha1.DNSZone{}).WithObjects(zone.DeepCopy()).Build()
	downstream := fake.NewClientBuilder().WithScheme(scheme).WithObjects(shadow).Build()
	return refusalFixture{
		r:          &DNSZoneReplicator{DownstreamClient: downstream, AccountingNamespace: "accounting", ZoneClaims: claims},
		upstream:   upstream,
		downstream: downstream,
		strategy:   fakeStrategy{namespace: refusalShadowNS, name: name, client: downstream},
		zone:       zone,
	}
}

func (f refusalFixture) admit(t *testing.T) (bool, time.Duration) {
	t.Helper()
	got, ok, err := f.r.admitZoneClaim(context.Background(), f.upstream, f.strategy, nil, "p1", f.zone)
	if err != nil {
		t.Fatal(err)
	}
	return ok, got.RequeueAfter
}

func (f refusalFixture) shadowExists(t *testing.T) bool {
	t.Helper()
	err := f.downstream.Get(context.Background(), client.ObjectKey{Namespace: refusalShadowNS, Name: f.zone.Name}, &dnsv1alpha1.DNSZone{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true
}

func (f refusalFixture) stored(t *testing.T) *dnsv1alpha1.DNSZone {
	t.Helper()
	var z dnsv1alpha1.DNSZone
	if err := f.upstream.Get(context.Background(), client.ObjectKeyFromObject(f.zone), &z); err != nil {
		t.Fatal(err)
	}
	return &z
}

func assertRefused(t *testing.T, z *dnsv1alpha1.DNSZone, reason string) {
	t.Helper()
	for _, c := range []string{CondAccepted, CondProgrammed} {
		cond := apimeta.FindStatusCondition(z.Status.Conditions, c)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != reason {
			t.Errorf("%s = %+v, want False/%s", c, cond, reason)
		}
	}
}

func TestAServingZoneDemotedByAReleaseLosesItsShadow(t *testing.T) {
	claims, _ := newClaimTestClaims(t, nil)
	ctx := context.Background()
	apex := claimTestZone("p1", "apex", "example.com")
	sub := claimTestZone("p2", "sub", "sub.example.com")
	deep := claimTestZone("p1", "deep", "a.sub.example.com")
	for _, c := range []dnsv1alpha1.ZoneClaimEntry{apex, sub, deep} {
		if _, _, err := claims.Admit(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	f := newRefusalFixture(t, claims, "deep", "a.sub.example.com")
	if ok, _ := f.admit(t); !ok {
		t.Fatal("a.sub.example.com is refused while its own project serves example.com")
	}

	if err := claims.Release(ctx, apex); err != nil {
		t.Fatal(err)
	}
	ok, after := f.admit(t)
	if ok {
		t.Fatal("a.sub.example.com is still admitted under another project's sub.example.com")
	}
	if after != zoneClaimRetryInterval {
		t.Errorf("requeue after %s, want %s", after, zoneClaimRetryInterval)
	}
	if f.shadowExists(t) {
		t.Error("the demoted zone's shadow still serves")
	}
	assertRefused(t, f.stored(t), ReasonDNSZoneInUse)
	if !zoneRefused(f.stored(t)) {
		t.Error("the record set replicator would keep mirroring the demoted zone's record sets")
	}
}

func TestReadmittingAnUnchangedClaimWritesNothing(t *testing.T) {
	claims, cl := newClaimTestClaims(t, nil)
	ctx := context.Background()
	zone := claimTestZone("p1", "apex", "example.com")
	if _, _, err := claims.Admit(ctx, zone); err != nil {
		t.Fatal(err)
	}
	var before, after dnsv1alpha1.ZoneClaimSet
	key := client.ObjectKey{Namespace: claimTestNS, Name: "example.com"}
	if err := cl.Get(ctx, key, &before); err != nil {
		t.Fatal(err)
	}
	if _, _, err := claims.Admit(ctx, zone); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(ctx, key, &after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion != before.ResourceVersion {
		t.Errorf("resourceVersion moved from %s to %s on an unchanged admission", before.ResourceVersion, after.ResourceVersion)
	}
}

func TestAPublicSuffixZoneIsRefused(t *testing.T) {
	claims, _ := newClaimTestClaims(t, nil)
	f := newRefusalFixture(t, claims, "suffix", "co.uk")
	ok, after := f.admit(t)
	if ok {
		t.Fatal("a zone for co.uk was admitted")
	}
	if after != 0 {
		t.Errorf("requeue after %s, want none", after)
	}
	assertRefused(t, f.stored(t), ReasonInvalidDomain)
}

func TestAZoneRefusedForAFullClaimSetRetries(t *testing.T) {
	claims, _ := newClaimTestClaims(t, nil)
	claims.MaxEntries = 1
	if _, _, err := claims.Admit(context.Background(), claimTestZone("p2", "other", "example.com")); err != nil {
		t.Fatal(err)
	}
	f := newRefusalFixture(t, claims, "shop", "shop.example.com")
	ok, after := f.admit(t)
	if ok {
		t.Fatal("a zone past the cap was admitted")
	}
	if after != zoneClaimRetryInterval {
		t.Errorf("requeue after %s, want %s", after, zoneClaimRetryInterval)
	}
	assertRefused(t, f.stored(t), ReasonClaimSetFull)
}

func TestZoneRefusedOnlyForClaimReasons(t *testing.T) {
	for _, tc := range []struct {
		status metav1.ConditionStatus
		reason string
		want   bool
	}{
		{metav1.ConditionFalse, ReasonDNSZoneInUse, true},
		{metav1.ConditionFalse, ReasonInvalidDomain, false},
		{metav1.ConditionFalse, ReasonClaimSetFull, false},
		{metav1.ConditionFalse, ReasonPending, false},
		{metav1.ConditionTrue, ReasonAccepted, false},
	} {
		z := &dnsv1alpha1.DNSZone{}
		apimeta.SetStatusCondition(&z.Status.Conditions, metav1.Condition{Type: CondAccepted, Status: tc.status, Reason: tc.reason})
		if got := zoneRefused(z); got != tc.want {
			t.Errorf("%s/%s refused = %v, want %v", tc.status, tc.reason, got, tc.want)
		}
	}
	if zoneRefused(&dnsv1alpha1.DNSZone{}) {
		t.Error("a zone with no Accepted condition is refused")
	}
}

type readerCluster struct {
	cluster.Cluster
	reader client.Reader
}

func (c readerCluster) GetAPIReader() client.Reader { return c.reader }

type oneClusterManager struct {
	fakeClusterManager
	cl  cluster.Cluster
	err error
}

func (m *oneClusterManager) GetCluster(context.Context, multicluster.ClusterName) (cluster.Cluster, error) {
	return m.cl, m.err
}

type failingReader struct{ client.Reader }

func (failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return apierrors.NewServiceUnavailable("unavailable")
}

func TestZoneGoneOnlyWhenTheZoneIsDefinitelyGone(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := dnsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	live := &dnsv1alpha1.DNSZone{}
	live.Namespace = "default"
	live.Name = "live"
	live.UID = "uid-live"
	live.Spec.DomainName = "Live.Example.com."
	present := fake.NewClientBuilder().WithScheme(scheme).WithObjects(live).Build()
	ref := func(name, uid string) dnsv1alpha1.ZoneClaimEntry {
		return dnsv1alpha1.ZoneClaimEntry{
			Name: "live.example.com",
			Zone: &dnsv1alpha1.ZoneClaimZone{Cluster: "p1", Namespace: "default", Name: name, UID: uid},
		}
	}
	otherName := func(e dnsv1alpha1.ZoneClaimEntry) dnsv1alpha1.ZoneClaimEntry {
		e.Name = "other.example.com"
		return e
	}

	for _, tc := range []struct {
		name string
		mgr  *oneClusterManager
		zone dnsv1alpha1.ZoneClaimEntry
		want bool
	}{
		{"deleted", &oneClusterManager{cl: readerCluster{reader: present}}, ref("missing", "uid-x"), true},
		{"recreated", &oneClusterManager{cl: readerCluster{reader: present}}, ref("live", "uid-old"), true},
		{"same zone", &oneClusterManager{cl: readerCluster{reader: present}}, ref("live", "uid-live"), false},
		{"imported without a UID", &oneClusterManager{cl: readerCluster{reader: present}}, ref("live", ""), false},
		{"imported for another name", &oneClusterManager{cl: readerCluster{reader: present}}, otherName(ref("live", "")), true},
		{"cluster unreachable for another name", &oneClusterManager{err: errors.New("no such cluster")}, otherName(ref("live", "")), false},
		{"read fails for another name", &oneClusterManager{cl: readerCluster{reader: failingReader{}}}, otherName(ref("live", "")), false},
		{"cluster unreachable", &oneClusterManager{err: errors.New("no such cluster")}, ref("missing", "uid-x"), false},
		{"read fails", &oneClusterManager{cl: readerCluster{reader: failingReader{}}}, ref("missing", "uid-x"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &DNSZoneReplicator{mgr: tc.mgr}
			got, err := r.zoneGone(context.Background(), tc.zone)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("gone = %v, want %v", got, tc.want)
			}
		})
	}
}
