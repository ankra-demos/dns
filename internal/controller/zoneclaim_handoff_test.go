// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"context"
	"testing"
	"time"

	networkingv1alpha "go.datum.net/network-services-operator/api/v1alpha"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
)

const handoffAccountingNS = "accounting"

type projectCluster struct {
	cluster.Cluster
	client client.Client
	scheme *runtime.Scheme
}

func (c projectCluster) GetClient() client.Client    { return c.client }
func (c projectCluster) GetAPIReader() client.Reader { return c.client }
func (c projectCluster) GetScheme() *runtime.Scheme  { return c.scheme }
func (c projectCluster) GetConfig() *rest.Config {
	return &rest.Config{Host: "http://127.0.0.1:1", Timeout: time.Millisecond}
}

type projectsManager struct {
	fakeClusterManager
	clusters map[string]projectCluster
}

func (m *projectsManager) GetCluster(_ context.Context, name multicluster.ClusterName) (cluster.Cluster, error) {
	if c, ok := m.clusters[string(name)]; ok {
		return c, nil
	}
	return nil, multicluster.ErrClusterNotFound
}

type handoff struct {
	t          *testing.T
	scheme     *runtime.Scheme
	mgr        *projectsManager
	downstream client.Client
	zones      *DNSZoneReplicator
	records    *DNSRecordSetReplicator
}

func newHandoff(t *testing.T, projects ...string) *handoff {
	t.Helper()
	scheme := newTestScheme(t)
	if err := networkingv1alpha.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h := &handoff{t: t, scheme: scheme, mgr: &projectsManager{clusters: map[string]projectCluster{}}}
	for _, p := range projects {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default", UID: types.UID(p + "-default")}}
		class := &dnsv1alpha1.DNSZoneClass{ObjectMeta: metav1.ObjectMeta{Name: "public"}}
		domain := &networkingv1alpha.Domain{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "example.com"},
			Spec:       networkingv1alpha.DomainSpec{DomainName: "example.com"},
			Status: networkingv1alpha.DomainStatus{Conditions: []metav1.Condition{
				{Type: networkingv1alpha.DomainConditionVerified, Status: metav1.ConditionTrue},
			}},
		}
		cl := fake.NewClientBuilder().WithScheme(scheme).
			WithStatusSubresource(&dnsv1alpha1.DNSZone{}, &dnsv1alpha1.DNSRecordSet{}, &networkingv1alpha.Domain{}).
			WithObjects(ns, class, domain).
			WithIndex(&networkingv1alpha.Domain{}, "spec.domainName", func(o client.Object) []string {
				return []string{o.(*networkingv1alpha.Domain).Spec.DomainName}
			}).
			WithIndex(&dnsv1alpha1.DNSRecordSet{}, "spec.dnsZoneRef.name", func(o client.Object) []string {
				return []string{o.(*dnsv1alpha1.DNSRecordSet).Spec.DNSZoneRef.Name}
			}).
			Build()
		h.mgr.clusters[p] = projectCluster{client: cl, scheme: scheme}
	}
	h.downstream = fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			obj.SetCreationTimestamp(metav1.Now())
			return c.Create(ctx, obj, opts...)
		},
	}).Build()
	h.zones = &DNSZoneReplicator{
		mgr:                 h.mgr,
		DownstreamClient:    h.downstream,
		AccountingNamespace: handoffAccountingNS,
		ZoneClaims: &ZoneClaims{
			Reader:     h.downstream,
			Writer:     h.downstream,
			Namespace:  handoffAccountingNS,
			MaxEntries: 256,
			Accounting: h.downstream,
		},
	}
	h.zones.ZoneClaims.ZoneGone = h.zones.zoneGone
	h.zones.ZoneClaims.ZoneServed = h.zones.zoneServed
	h.records = &DNSRecordSetReplicator{mgr: h.mgr, DownstreamClient: h.downstream, ZoneClaims: true}
	return h
}

func (h *handoff) client(project string) client.Client { return h.mgr.clusters[project].client }

func (h *handoff) createZone(project, name, domain string) {
	h.t.Helper()
	z := &dnsv1alpha1.DNSZone{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID(project + "-" + name), Finalizers: []string{dnsZoneFinalizer}},
		Spec:       dnsv1alpha1.DNSZoneSpec{DomainName: domain, DNSZoneClassName: "public"},
	}
	if err := h.client(project).Create(context.Background(), z); err != nil {
		h.t.Fatal(err)
	}
}

func (h *handoff) setVerified(verified bool, projects ...string) {
	h.t.Helper()
	ctx := context.Background()
	cond := metav1.Condition{Type: networkingv1alpha.DomainConditionVerified, Status: metav1.ConditionFalse, Reason: "Test"}
	if verified {
		cond.Status = metav1.ConditionTrue
	}
	for _, p := range projects {
		var d networkingv1alpha.Domain
		if err := h.client(p).Get(ctx, client.ObjectKey{Namespace: "default", Name: "example.com"}, &d); err != nil {
			h.t.Fatal(err)
		}
		apimeta.SetStatusCondition(&d.Status.Conditions, cond)
		if err := h.client(p).Status().Update(ctx, &d); err != nil {
			h.t.Fatal(err)
		}
	}
}

func (h *handoff) reconcileZone(project, name string) ctrl.Result {
	h.t.Helper()
	res, err := h.zones.Reconcile(context.Background(), mcreconcile.Request{
		ClusterName: multicluster.ClusterName(project),
		Request:     ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: name}},
	})
	if err != nil {
		h.t.Fatalf("reconcile %s/%s: %v", project, name, err)
	}
	return res
}

func (h *handoff) reconcileRecordSet(project, name string) ctrl.Result {
	h.t.Helper()
	res, err := h.records.Reconcile(context.Background(), mcreconcile.Request{
		ClusterName: multicluster.ClusterName(project),
		Request:     ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: name}},
	})
	if err != nil {
		h.t.Fatalf("reconcile record set %s/%s: %v", project, name, err)
	}
	return res
}

func (h *handoff) zone(project, name string) *dnsv1alpha1.DNSZone {
	h.t.Helper()
	var z dnsv1alpha1.DNSZone
	if err := h.client(project).Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, &z); err != nil {
		h.t.Fatal(err)
	}
	return &z
}

func (h *handoff) shadowNamespace(project string) string { return "ns-" + project + "-default" }

func (h *handoff) shadowExists(project, name string) bool {
	h.t.Helper()
	err := h.downstream.Get(context.Background(), client.ObjectKey{Namespace: h.shadowNamespace(project), Name: name}, &dnsv1alpha1.DNSZone{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		h.t.Fatal(err)
	}
	return true
}

func (h *handoff) deleteZone(project, name string) {
	h.t.Helper()
	ctx := context.Background()
	if err := h.client(project).Delete(ctx, h.zone(project, name)); err != nil {
		h.t.Fatal(err)
	}
	h.reconcileZone(project, name)
	shadow := &dnsv1alpha1.DNSZone{ObjectMeta: metav1.ObjectMeta{Namespace: h.shadowNamespace(project), Name: name}}
	if err := h.downstream.Delete(ctx, shadow); client.IgnoreNotFound(err) != nil {
		h.t.Fatal(err)
	}
	h.reconcileZone(project, name)
	if err := h.client(project).Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, &dnsv1alpha1.DNSZone{}); !apierrors.IsNotFound(err) {
		h.t.Fatalf("zone %s/%s still exists after its shadow was removed: %v", project, name, err)
	}
}

func (h *handoff) admitted(project, name string) {
	h.t.Helper()
	if res := h.reconcileZone(project, name); res.RequeueAfter != zoneClaimRetryInterval {
		h.t.Errorf("%s/%s requeues after %s, want %s so a lost claim is noticed", project, name, res.RequeueAfter, zoneClaimRetryInterval)
	}
	if !h.shadowExists(project, name) {
		h.t.Errorf("%s/%s has no shadow, want it serving", project, name)
	}
}

func (h *handoff) refused(project, name string) {
	h.t.Helper()
	if res := h.reconcileZone(project, name); res.RequeueAfter != zoneClaimRetryInterval {
		h.t.Errorf("%s/%s requeues after %s, want %s", project, name, res.RequeueAfter, zoneClaimRetryInterval)
	}
	if h.shadowExists(project, name) {
		h.t.Errorf("%s/%s still has a shadow while refused", project, name)
	}
	cond := apimeta.FindStatusCondition(h.zone(project, name).Status.Conditions, CondAccepted)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != ReasonDNSZoneInUse {
		h.t.Errorf("%s/%s Accepted = %+v, want False/DNSZoneInUse", project, name, cond)
	}
}

func TestZoneClaimHandoffThroughTheControllers(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.createZone("p1", "deep", "a.sub.example.com")

	h.admitted("p1", "apex")
	h.refused("p2", "sub")
	h.admitted("p1", "deep")

	rs := &dnsv1alpha1.DNSRecordSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "www", UID: "p1-www"},
		Spec: dnsv1alpha1.DNSRecordSetSpec{
			DNSZoneRef: corev1.LocalObjectReference{Name: "deep"},
			RecordType: dnsv1alpha1.RRTypeA,
			Records:    []dnsv1alpha1.RecordEntry{{Name: "www", A: &dnsv1alpha1.ARecordSpec{Content: "192.0.2.1"}}},
		},
	}
	if err := h.client("p1").Create(context.Background(), rs); err != nil {
		t.Fatal(err)
	}

	h.deleteZone("p1", "apex")

	h.refused("p1", "deep")
	var res ctrl.Result
	for range 3 {
		res = h.reconcileRecordSet("p1", "www")
	}
	if res.RequeueAfter != zoneClaimRetryInterval {
		t.Errorf("record set under the refused zone requeues after %s, want %s", res.RequeueAfter, zoneClaimRetryInterval)
	}
	var mirrored dnsv1alpha1.DNSRecordSetList
	if err := h.downstream.List(context.Background(), &mirrored); err != nil {
		t.Fatal(err)
	}
	if len(mirrored.Items) != 0 {
		t.Errorf("the refused zone's record sets were mirrored downstream: %d", len(mirrored.Items))
	}

	h.admitted("p2", "sub")
}

func TestASameNameZoneRetriesWhileClaimsAreOn(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.createZone("p1", "first", "example.com")
	h.createZone("p2", "second", "example.com")

	h.admitted("p1", "first")
	if res := h.reconcileZone("p2", "second"); res.RequeueAfter != zoneClaimRetryInterval {
		t.Errorf("a same-name zone requeues after %s, want %s", res.RequeueAfter, zoneClaimRetryInterval)
	}

	h.deleteZone("p1", "first")
	h.admitted("p2", "second")
}

func TestASameNameZoneIsNotRetriedWhileClaimsAreOff(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.zones.ZoneClaims = nil
	h.createZone("p1", "first", "example.com")
	h.createZone("p2", "second", "example.com")

	h.reconcileZone("p1", "first")
	if res := h.reconcileZone("p2", "second"); !res.IsZero() {
		t.Errorf("a same-name zone requeues with claims off: %+v", res)
	}
	cond := apimeta.FindStatusCondition(h.zone("p2", "second").Status.Conditions, CondAccepted)
	if cond == nil || cond.Reason != ReasonDNSZoneInUse {
		t.Errorf("Accepted = %+v, want DNSZoneInUse", cond)
	}
}

func TestAWinnerWaitsForTheDemotedZoneToStopServing(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.createZone("p1", "deep", "a.sub.example.com")
	h.admitted("p1", "apex")
	h.refused("p2", "sub")
	h.admitted("p1", "deep")

	h.deleteZone("p1", "apex")

	if res := h.reconcileZone("p2", "sub"); res.RequeueAfter != zoneWithdrawalRetryInterval {
		t.Errorf("p2/sub requeues after %s, want %s", res.RequeueAfter, zoneWithdrawalRetryInterval)
	}
	if h.shadowExists("p2", "sub") {
		t.Error("p2/sub serves while p1's a.sub.example.com still serves")
	}
	cond := apimeta.FindStatusCondition(h.zone("p2", "sub").Status.Conditions, CondAccepted)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != ReasonPendingPreviousZoneRemoval {
		t.Errorf("p2/sub Accepted = %+v, want False/PendingPreviousZoneRemoval", cond)
	}
	if !h.shadowExists("p1", "deep") {
		t.Fatal("p1/deep stopped serving before its own reconcile")
	}

	h.refused("p1", "deep")
	h.admitted("p2", "sub")
}

func TestZoneServedUnlessTheShadowIsDefinitelyGone(t *testing.T) {
	h := newHandoff(t, "p1")
	h.createZone("p1", "apex", "example.com")
	h.admitted("p1", "apex")
	ctx := context.Background()
	entry := func(name, project, namespace, zone string) dnsv1alpha1.ZoneClaimEntry {
		return dnsv1alpha1.ZoneClaimEntry{Name: name, Zone: &dnsv1alpha1.ZoneClaimZone{Cluster: project, Namespace: namespace, Name: zone}}
	}
	for _, tc := range []struct {
		name  string
		entry dnsv1alpha1.ZoneClaimEntry
		want  bool
	}{
		{"shadow exists", entry("example.com", "p1", "default", "apex"), true},
		{"shadow serves another name", entry("b.example.com", "p1", "default", "apex"), false},
		{"no shadow", entry("example.com", "p1", "default", "other"), false},
		{"namespace gone", entry("example.com", "p1", "gone", "apex"), false},
		{"cluster unreachable", entry("example.com", "p9", "default", "apex"), true},
	} {
		got, err := h.zones.zoneServed(ctx, tc.entry)
		if err != nil {
			t.Fatal(err)
		}
		if got != tc.want {
			t.Errorf("%s: served = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestARefusedZoneDoesNotLockTheOwnerOutOfItsSubdomain(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.createZone("p1", "mine", "sub.example.com")

	h.admitted("p1", "apex")
	h.refused("p2", "sub")
	h.admitted("p1", "mine")
}

func TestADemotedZoneReleasesItsExactName(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.createZone("p1", "mine", "sub.example.com")
	h.admitted("p1", "apex")
	h.refused("p2", "sub")
	h.admitted("p1", "mine")

	h.deleteZone("p1", "apex")

	h.refused("p1", "mine")
	h.admitted("p2", "sub")

	h.deleteZone("p2", "sub")
	err := h.downstream.Get(context.Background(), client.ObjectKey{Namespace: handoffAccountingNS, Name: "sub.example.com"}, &corev1.ConfigMap{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("sub.example.com is still recorded after its last zone was deleted: %v", err)
	}
	h.admitted("p1", "mine")
}

func TestAZoneDemotedWhileCreatingItsShadowWithdraws(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.createZone("p1", "deep", "a.sub.example.com")
	h.admitted("p1", "apex")
	h.refused("p2", "sub")

	raced := false
	racing := interceptor.NewClient(h.downstream.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*dnsv1alpha1.DNSZone); ok && obj.GetName() == "deep" && !raced {
				raced = true
				h.deleteZone("p1", "apex")
				h.reconcileZone("p2", "sub")
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	h.zones.DownstreamClient = racing
	h.zones.ZoneClaims.Reader = racing
	h.zones.ZoneClaims.Writer = racing

	h.reconcileZone("p1", "deep")
	if !raced {
		t.Fatal("p1/deep never created its shadow")
	}
	if h.shadowExists("p1", "deep") && h.shadowExists("p2", "sub") {
		t.Error("p1 and p2 both serve overlapping names")
	}
}

func TestAnOrphanedShadowKeepsItsClaim(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.createZone("p1", "deep", "a.sub.example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.admitted("p1", "deep")
	h.refused("p2", "sub")

	ctx := context.Background()
	deep := h.zone("p1", "deep")
	deep.Finalizers = nil
	if err := h.client("p1").Update(ctx, deep); err != nil {
		t.Fatal(err)
	}
	if err := h.client("p1").Delete(ctx, deep); err != nil {
		t.Fatal(err)
	}
	if !h.shadowExists("p1", "deep") {
		t.Fatal("p1/deep's shadow is gone, want it orphaned")
	}

	h.refused("p2", "sub")
}

func TestAZoneRefusedForAFullClaimSetTakesNoName(t *testing.T) {
	h := newHandoff(t, "p1", "p2")
	h.zones.ZoneClaims.MaxEntries = 1
	h.createZone("p1", "apex", "example.com")
	h.createZone("p2", "sub", "sub.example.com")
	h.createZone("p1", "mine", "sub.example.com")
	h.admitted("p1", "apex")
	h.reconcileZone("p2", "sub")

	h.zones.ZoneClaims.MaxEntries = 256
	h.admitted("p1", "mine")
}

func TestZoneServedReadsTheShadowUncached(t *testing.T) {
	h := newHandoff(t, "p1")
	h.createZone("p1", "apex", "example.com")
	h.admitted("p1", "apex")
	h.zones.DownstreamClient = interceptor.NewClient(h.downstream.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*dnsv1alpha1.DNSZone); ok {
				return apierrors.NewNotFound(dnsv1alpha1.GroupVersion.WithResource("dnszones").GroupResource(), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	served, err := h.zones.zoneServed(context.Background(), dnsv1alpha1.ZoneClaimEntry{Name: "example.com", Zone: &dnsv1alpha1.ZoneClaimZone{Cluster: "p1", Namespace: "default", Name: "apex"}})
	if err != nil {
		t.Fatal(err)
	}
	if !served {
		t.Error("a shadow missing from the cache is read as gone")
	}
}
