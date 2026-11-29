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

const zoneClaimRetryInterval = time.Minute

var (
	errInvalidDomain = errors.New("zone name has no registered domain")
	errClaimSetFull  = errors.New("claim set is full")
)

type ZoneClaims struct {
	// Reader must be uncached: every update is guarded by the resourceVersion
	// it read.
	Reader     client.Reader
	Writer     client.Writer
	Namespace  string
	MaxEntries int

	// ZoneGone reports whether the zone bound to an entry no longer exists.
	// It returns false unless the zone is definitely gone.
	ZoneGone func(ctx context.Context, zone dnsv1alpha1.ZoneClaimZone) (bool, error)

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

func boundTo(e dnsv1alpha1.ZoneClaimEntry, zone *dnsv1alpha1.ZoneClaimZone) bool {
	if e.Zone == nil {
		return false
	}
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
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		set, exists, err := z.get(ctx, setName)
		if err != nil {
			return err
		}
		now := z.timeNow()
		read := set.Spec.Entries
		entries := read
		i := slices.IndexFunc(entries, func(e dnsv1alpha1.ZoneClaimEntry) bool { return boundTo(e, claim.Zone) })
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
			gone, err := z.ZoneGone(ctx, *entries[b].Zone)
			if err != nil {
				return err
			}
			if !gone {
				break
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
		}
		entry = entries[i]
		blocker = nil
		if b := blockerOf(entries, i); b >= 0 {
			blocker = &entries[b]
		}
		return nil
	})
	return entry, blocker, err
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
		i := slices.IndexFunc(set.Spec.Entries, func(e dnsv1alpha1.ZoneClaimEntry) bool { return boundTo(e, claim.Zone) })
		if i < 0 {
			return nil
		}
		set.Spec.Entries = evaluateZoneClaims(slices.Delete(slices.Clone(set.Spec.Entries), i, i+1), z.timeNow())
		return z.write(ctx, set, true)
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
	case errors.Is(err, errClaimSetFull):
		msg := fmt.Sprintf("The claim set for %s holds its maximum number of zones.", upstream.Spec.DomainName)
		return ctrl.Result{RequeueAfter: zoneClaimRetryInterval}, false, r.refuseZone(ctx, c, events, upstream, ReasonClaimSetFull, msg)
	case err != nil:
		return ctrl.Result{}, false, err
	case entry.State != dnsv1alpha1.ZoneClaimActive:
		if err := r.refuseZone(ctx, c, events, upstream, ReasonDNSZoneInUse, zoneClaimMessage(entry, blocker)); err != nil {
			return ctrl.Result{}, false, err
		}
		return ctrl.Result{RequeueAfter: zoneClaimRetryInterval}, false, r.deleteShadowZone(ctx, strategy, upstream)
	}
	return ctrl.Result{}, true, nil
}

func (r *DNSZoneReplicator) refuseZone(ctx context.Context, c client.Client, events EventClient, upstream *dnsv1alpha1.DNSZone, reason, msg string) error {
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
		return nil
	}
	if err := c.Status().Patch(ctx, upstream, client.MergeFrom(base)); err != nil {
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

func (r *DNSZoneReplicator) deleteShadowZone(ctx context.Context, strategy downstreamclient.ResourceStrategy, upstream *dnsv1alpha1.DNSZone) error {
	md, err := strategy.ObjectMetaFromUpstreamObject(ctx, upstream)
	if err != nil {
		return err
	}
	shadow := &dnsv1alpha1.DNSZone{}
	shadow.Namespace = md.Namespace
	shadow.Name = md.Name
	if err := r.DownstreamClient.Delete(ctx, shadow); err != nil {
		return client.IgnoreNotFound(err)
	}
	log.FromContext(ctx).Info("deleted the shadow zone of a contested zone", "namespace", md.Namespace, "name", md.Name)
	return nil
}

func (r *DNSZoneReplicator) zoneGone(ctx context.Context, zone dnsv1alpha1.ZoneClaimZone) (bool, error) {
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
	return zone.UID != "" && string(current.UID) != zone.UID, nil
}

func zoneRefused(zone *dnsv1alpha1.DNSZone) bool {
	accepted := apimeta.FindStatusCondition(zone.Status.Conditions, CondAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionFalse {
		return false
	}
	return accepted.Reason == ReasonDNSZoneInUse
}
