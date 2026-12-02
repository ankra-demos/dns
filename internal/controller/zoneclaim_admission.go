// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
	downstreamclient "go.miloapis.com/dns/internal/downstreamclient"
)

const (
	zoneClaimRetryInterval      = time.Minute
	zoneWithdrawalRetryInterval = 10 * time.Second
)

var (
	errInvalidDomain = errors.New("zone name has no registered domain")
	errClaimSetFull  = errors.New("claim set is full")
	errImportTooBig  = fmt.Errorf("%w: too many accounting records and platform zones to import", errClaimSetFull)
	errStillServed   = errors.New("an overlapping zone of another project is still served")
)

type ZoneClaims struct {
	// Reader must be uncached: every update is guarded by the resourceVersion
	// it read.
	Reader     client.Reader
	Writer     client.Writer
	Namespace  string
	MaxEntries int

	// Accounting lists the accounting ConfigMaps and the authoritative
	// cluster's zones when a claim set is first built. It must be uncached:
	// which entries count as serving is decided once and never revisited.
	Accounting client.Reader

	// ZoneGone reports whether the zone bound to an entry no longer exists or
	// no longer claims the entry's name. It returns false unless that is
	// definite.
	ZoneGone func(ctx context.Context, entry dnsv1alpha1.ZoneClaimEntry) (bool, error)

	// ZoneServed reports whether the zone bound to an entry still has a shadow
	// serving the entry's name. It returns true unless that shadow is
	// definitely gone.
	ZoneServed func(ctx context.Context, entry dnsv1alpha1.ZoneClaimEntry) (bool, error)

	now func() metav1.Time
}

func (z *ZoneClaims) timeNow() metav1.Time {
	if z.now != nil {
		return z.now()
	}
	return metav1.Now()
}

func zoneClaimFor(cluster string, zone *dnsv1alpha1.DNSZone) dnsv1alpha1.ZoneClaimEntry {
	cluster = zoneOwnerKey(cluster)
	return dnsv1alpha1.ZoneClaimEntry{
		Name:    normalizeDomainName(zone.Spec.DomainName),
		Project: &dnsv1alpha1.ZoneClaimProject{Name: cluster},
		Zone: &dnsv1alpha1.ZoneClaimZone{
			Cluster:   cluster,
			Namespace: zone.Namespace,
			Name:      zone.Name,
			UID:       string(zone.UID),
		},
	}
}

func boundTo(e, claim dnsv1alpha1.ZoneClaimEntry) bool {
	if e.Zone == nil || e.Name != claim.Name {
		return false
	}
	zone := claim.Zone
	if e.Zone.UID != "" {
		return e.Zone.UID == zone.UID
	}
	return e.Zone.Cluster == zone.Cluster && e.Zone.Namespace == zone.Namespace && e.Zone.Name == zone.Name
}

func (z *ZoneClaims) Admit(ctx context.Context, claim dnsv1alpha1.ZoneClaimEntry) (entry dnsv1alpha1.ZoneClaimEntry, blocker *dnsv1alpha1.ZoneClaimEntry, err error) {
	setName, err := registeredDomain(claim.Name)
	if err != nil {
		return entry, nil, fmt.Errorf("%w: %w", errInvalidDomain, err)
	}
	var final []dnsv1alpha1.ZoneClaimEntry
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		set, exists, err := z.get(ctx, setName)
		if err != nil {
			return err
		}
		if !exists {
			if set.Spec.Entries, err = z.importZoneClaims(ctx, setName); err != nil {
				return err
			}
		}
		now := z.timeNow()
		read := set.Spec.Entries
		entries := read
		i := slices.IndexFunc(entries, func(e dnsv1alpha1.ZoneClaimEntry) bool { return boundTo(e, claim) })
		if i < 0 {
			if len(entries) >= z.MaxEntries {
				return errClaimSetFull
			}
			claim.Since = now
			entries = append(slices.Clone(entries), claim)
			i = len(entries) - 1
		} else if entries[i].Zone.UID == "" {
			entries = slices.Clone(entries)
			bound := *entries[i].Zone
			bound.UID = claim.Zone.UID
			entries[i].Zone = &bound
		}
		for {
			entries = evaluateZoneClaims(entries, now)
			b := blockerOf(entries, i)
			if b < 0 || entries[b].Zone == nil || entries[b].OperatorSeeded {
				break
			}
			gone, err := z.ZoneGone(ctx, entries[b])
			if err != nil {
				return err
			}
			if !gone {
				break
			}
			if z.ZoneServed != nil {
				served, err := z.ZoneServed(ctx, entries[b])
				if err != nil {
					return err
				}
				if served {
					log.FromContext(ctx).V(1).Info("keeping the claim of a deleted zone whose shadow remains",
						"claimSet", setName, "name", entries[b].Name, "zone", entries[b].Zone)
					break
				}
			}
			log.FromContext(ctx).Info("dropping the claim of a zone that no longer exists",
				"claimSet", setName, "name", entries[b].Name, "zone", entries[b].Zone)
			entries = slices.Delete(slices.Clone(entries), b, b+1)
			if b < i {
				i--
			}
		}
		if !exists || !apiequality.Semantic.DeepEqual(read, entries) {
			set.Spec.Entries = entries
			if err := z.write(ctx, set, exists); err != nil {
				return err
			}
			if !exists && len(read) > 0 {
				log.FromContext(ctx).Info("imported a claim set from the accounting records",
					"claimSet", setName, "entries", len(read))
			}
		}
		observeZoneClaimSet(setName, entries)
		final = entries
		entry = entries[i]
		blocker = nil
		if b := blockerOf(entries, i); b >= 0 {
			blocker = &entries[b]
		}
		return nil
	})
	if err != nil || entry.State != dnsv1alpha1.ZoneClaimActive {
		return entry, blocker, err
	}
	blocker, err = z.stillServed(ctx, entry, final)
	if err == nil && blocker != nil {
		err = errStillServed
	}
	return entry, blocker, err
}

// stillServed returns a zone of another project that overlaps entry, lost its
// claim, and still has a shadow. Entry waits for it so two projects never serve
// overlapping names at once.
func (z *ZoneClaims) stillServed(ctx context.Context, entry dnsv1alpha1.ZoneClaimEntry, entries []dnsv1alpha1.ZoneClaimEntry) (*dnsv1alpha1.ZoneClaimEntry, error) {
	if z.ZoneServed == nil {
		return nil, nil
	}
	for _, e := range entries {
		if e.State == dnsv1alpha1.ZoneClaimActive || e.Zone == nil || e.OperatorSeeded || sameClaimProject(e, entry) {
			continue
		}
		if e.Name != entry.Name && !domainCovers(e.Name, entry.Name) && !domainCovers(entry.Name, e.Name) {
			continue
		}
		served, err := z.ZoneServed(ctx, e)
		if err != nil {
			return nil, err
		}
		if served {
			return &e, nil
		}
	}
	return nil, nil
}

func (z *ZoneClaims) Release(ctx context.Context, claim dnsv1alpha1.ZoneClaimEntry) error {
	setName, err := registeredDomain(claim.Name)
	if err != nil {
		return nil
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		set, exists, err := z.get(ctx, setName)
		if err != nil || !exists {
			return err
		}
		i := slices.IndexFunc(set.Spec.Entries, func(e dnsv1alpha1.ZoneClaimEntry) bool { return boundTo(e, claim) })
		if i < 0 {
			return nil
		}
		set.Spec.Entries = evaluateZoneClaims(slices.Delete(slices.Clone(set.Spec.Entries), i, i+1), z.timeNow())
		if err := z.write(ctx, set, true); err != nil {
			return err
		}
		observeZoneClaimSet(setName, set.Spec.Entries)
		return nil
	})
}

func (z *ZoneClaims) get(ctx context.Context, name string) (*dnsv1alpha1.ZoneClaimSet, bool, error) {
	set := &dnsv1alpha1.ZoneClaimSet{}
	err := z.Reader.Get(ctx, client.ObjectKey{Namespace: z.Namespace, Name: name}, set)
	if apierrors.IsNotFound(err) {
		set = &dnsv1alpha1.ZoneClaimSet{}
		set.Namespace = z.Namespace
		set.Name = name
		return set, false, nil
	}
	return set, err == nil, err
}

// write creates or updates the set at the resourceVersion it was read with.
// A create that loses a race reports a conflict so the caller reads again.
func (z *ZoneClaims) write(ctx context.Context, set *dnsv1alpha1.ZoneClaimSet, exists bool) error {
	if exists {
		return z.Writer.Update(ctx, set)
	}
	err := z.Writer.Create(ctx, set)
	if apierrors.IsAlreadyExists(err) {
		return apierrors.NewConflict(dnsv1alpha1.GroupVersion.WithResource("zoneclaimsets").GroupResource(), set.Name, err)
	}
	return err
}

// blockerOf returns the index of the earlier entry that left entries[i]
// Contested, or -1.
func blockerOf(entries []dnsv1alpha1.ZoneClaimEntry, i int) int {
	e := entries[i]
	if e.State != dnsv1alpha1.ZoneClaimContested {
		return -1
	}
	for j := range i {
		b := entries[j]
		if b.State == dnsv1alpha1.ZoneClaimContested {
			continue
		}
		switch {
		case e.Reason == dnsv1alpha1.ZoneClaimDuplicateZoneInProject:
			if b.State == dnsv1alpha1.ZoneClaimActive && b.Name == e.Name && sameClaimProject(b, e) {
				return j
			}
		case b.Name == e.BlockedBy && !sameClaimProject(b, e) && (!b.PreexistingOverlap || !e.PreexistingOverlap):
			return j
		}
	}
	return -1
}

// zoneClaimMessage explains a Contested entry without naming the other
// project, so a refusal doesn't reveal who uses a domain.
func zoneClaimMessage(e dnsv1alpha1.ZoneClaimEntry, blocker *dnsv1alpha1.ZoneClaimEntry) string {
	switch e.Reason {
	case dnsv1alpha1.ZoneClaimClaimedByAnotherProject:
		return fmt.Sprintf("%s is claimed by another project.", e.BlockedBy)
	case dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject:
		return fmt.Sprintf("%s, a parent of %s, is claimed by another project.", e.BlockedBy, e.Name)
	case dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject:
		return fmt.Sprintf("%s, under %s, is claimed by another project.", e.BlockedBy, e.Name)
	case dnsv1alpha1.ZoneClaimDuplicateZoneInProject:
		if blocker != nil && blocker.Zone != nil {
			return fmt.Sprintf("Zone %s/%s in this project already serves %s.", blocker.Zone.Namespace, blocker.Zone.Name, e.Name)
		}
		return fmt.Sprintf("Another zone in this project already serves %s.", e.Name)
	}
	return fmt.Sprintf("%s is claimed by another project.", e.Name)
}

// admitZoneClaim reports admitted=false when the zone must not be served, after
// recording why on the zone. The refusal is recorded before the shadow is
// deleted so the record set replicator stops recreating the shadow's record
// sets.
func (r *DNSZoneReplicator) admitZoneClaim(ctx context.Context, c client.Client, strategy downstreamclient.ResourceStrategy, events EventClient, cluster string, upstream *dnsv1alpha1.DNSZone) (ctrl.Result, bool, error) {
	entry, blocker, err := r.ZoneClaims.Admit(ctx, zoneClaimFor(cluster, upstream))
	switch {
	case errors.Is(err, errInvalidDomain):
		msg := fmt.Sprintf("%s is a public suffix, so no zone can claim it.", upstream.Spec.DomainName)
		return ctrl.Result{}, false, r.refuseZone(ctx, c, events, upstream, ReasonInvalidDomain, msg)
	case errors.Is(err, errImportTooBig):
		msg := fmt.Sprintf("The registered domain of %s has more existing zones than its claim set can hold, so claims for it can't be turned on. Zones in it that already serve keep serving. An operator must raise zoneClaims.maxEntries, up to 1024.", upstream.Spec.DomainName)
		return ctrl.Result{RequeueAfter: zoneClaimRetryInterval}, false, r.refuseZone(ctx, c, events, upstream, ReasonClaimSetFull, msg)
	case errors.Is(err, errClaimSetFull):
		msg := fmt.Sprintf("The claim set for %s holds its maximum number of zones.", upstream.Spec.DomainName)
		return ctrl.Result{RequeueAfter: zoneClaimRetryInterval}, false, r.refuseZone(ctx, c, events, upstream, ReasonClaimSetFull, msg)
	case errors.Is(err, errStillServed):
		msg := fmt.Sprintf("Waiting for another project's zone for %s to stop serving.", blocker.Name)
		_, err := r.patchNotReady(ctx, c, upstream, ReasonPendingPreviousZoneRemoval, msg)
		return ctrl.Result{RequeueAfter: zoneWithdrawalRetryInterval}, false, err
	case err != nil:
		return ctrl.Result{}, false, err
	case entry.State != dnsv1alpha1.ZoneClaimActive:
		if err := r.refuseZone(ctx, c, events, upstream, ReasonDNSZoneInUse, zoneClaimMessage(entry, blocker)); err != nil {
			return ctrl.Result{}, false, err
		}
		res := ctrl.Result{RequeueAfter: zoneClaimRetryInterval}
		gone, err := r.deleteShadowZone(ctx, strategy, upstream)
		if err != nil || !gone {
			return res, false, err
		}
		owner := fmt.Sprintf("%s/%s/%s", cluster, upstream.Namespace, upstream.Name)
		return res, false, r.cleanupZoneAccounting(ctx, upstream, owner)
	}
	return ctrl.Result{}, true, nil
}

func (r *DNSZoneReplicator) refuseZone(ctx context.Context, c client.Client, events EventClient, upstream *dnsv1alpha1.DNSZone, reason, msg string) error {
	changed, err := r.patchNotReady(ctx, c, upstream, reason, msg)
	if err != nil || !changed {
		return err
	}
	emitZoneEvent(ctx, events,
		ZoneEventData{Zone: upstream, FailReason: msg},
		corev1.EventTypeWarning,
		EventReasonZoneProgrammingFailed,
		ActivityTypeZoneProgrammingFailed,
		"DNSZone %q programming failed: %s",
		upstream.Name, msg,
	)
	return nil
}

func (r *DNSZoneReplicator) patchNotReady(ctx context.Context, c client.Client, upstream *dnsv1alpha1.DNSZone, reason, msg string) (bool, error) {
	base := upstream.DeepCopy()
	changed := false
	for _, t := range []string{CondAccepted, CondProgrammed} {
		if apimeta.SetStatusCondition(&upstream.Status.Conditions, metav1.Condition{
			Type:               t,
			Status:             metav1.ConditionFalse,
			Reason:             reason,
			Message:            msg,
			ObservedGeneration: upstream.Generation,
		}) {
			changed = true
		}
	}
	if !changed {
		return false, nil
	}
	return true, c.Status().Patch(ctx, upstream, client.MergeFrom(base))
}

// deleteShadowZone reports gone=true once an uncached read confirms the shadow
// no longer exists.
func (r *DNSZoneReplicator) deleteShadowZone(ctx context.Context, strategy downstreamclient.ResourceStrategy, upstream *dnsv1alpha1.DNSZone) (bool, error) {
	md, err := strategy.ObjectMetaFromUpstreamObject(ctx, upstream)
	if err != nil {
		return false, err
	}
	shadow := &dnsv1alpha1.DNSZone{}
	shadow.Namespace = md.Namespace
	shadow.Name = md.Name
	if err := r.DownstreamClient.Delete(ctx, shadow); err == nil {
		log.FromContext(ctx).Info("deleted the shadow zone of a contested zone", "namespace", md.Namespace, "name", md.Name)
	} else if !apierrors.IsNotFound(err) {
		return false, err
	}
	err = r.ZoneClaims.Reader.Get(ctx, client.ObjectKeyFromObject(shadow), &dnsv1alpha1.DNSZone{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	return false, err
}

func (r *DNSZoneReplicator) zoneGone(ctx context.Context, entry dnsv1alpha1.ZoneClaimEntry) (bool, error) {
	zone := *entry.Zone
	cl, err := r.mgr.GetCluster(ctx, multicluster.ClusterName(zone.Cluster))
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot reach the cluster of a blocking zone; keeping its claim", "zone", zone, "error", err.Error())
		return false, nil
	}
	var current dnsv1alpha1.DNSZone
	err = cl.GetAPIReader().Get(ctx, client.ObjectKey{Namespace: zone.Namespace, Name: zone.Name}, &current)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot read a blocking zone; keeping its claim", "zone", zone, "error", err.Error())
		return false, nil
	}
	if zone.UID != "" && string(current.UID) != zone.UID {
		return true, nil
	}
	return normalizeDomainName(current.Spec.DomainName) != entry.Name, nil
}

func (r *DNSZoneReplicator) zoneServed(ctx context.Context, entry dnsv1alpha1.ZoneClaimEntry) (bool, error) {
	zone := *entry.Zone
	cl, err := r.mgr.GetCluster(ctx, multicluster.ClusterName(zone.Cluster))
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot reach the cluster of an overlapping zone; assuming it is still served", "zone", zone, "error", err.Error())
		return true, nil
	}
	strategy := downstreamclient.NewMappedNamespaceResourceStrategy(multicluster.ClusterName(zone.Cluster), cl.GetClient(), r.DownstreamClient)
	md, err := strategy.ObjectMetaFromUpstreamObject(ctx, &metav1.ObjectMeta{Namespace: zone.Namespace, Name: zone.Name})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot find the shadow of an overlapping zone; assuming it is still served", "zone", zone, "error", err.Error())
		return true, nil
	}
	var shadow dnsv1alpha1.DNSZone
	err = r.ZoneClaims.Reader.Get(ctx, client.ObjectKey{Namespace: md.Namespace, Name: md.Name}, &shadow)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot read the shadow of an overlapping zone; assuming it is still served", "zone", zone, "error", err.Error())
		return true, nil
	}
	return normalizeDomainName(shadow.Spec.DomainName) == entry.Name, nil
}

func zoneRefused(zone *dnsv1alpha1.DNSZone) bool {
	accepted := apimeta.FindStatusCondition(zone.Status.Conditions, CondAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionFalse {
		return false
	}
	return accepted.Reason == ReasonDNSZoneInUse
}
