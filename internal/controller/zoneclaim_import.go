// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
	"go.miloapis.com/dns/internal/downstreamclient"
)

var zoneClaimPreexistingOverlap = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "dns_operator_zone_claim_preexisting_overlap_entries",
	Help: "Entries in a claim set marked preexistingOverlap: zones that already served overlapping another project's zone when claim sets were turned on.",
}, []string{"claim_set"})

func init() {
	ctrlmetrics.Registry.MustRegister(zoneClaimPreexistingOverlap)
}

func observeZoneClaimSet(name string, entries []dnsv1alpha1.ZoneClaimEntry) {
	n := 0
	for _, e := range entries {
		if e.PreexistingOverlap {
			n++
		}
	}
	if n == 0 {
		zoneClaimPreexistingOverlap.DeleteLabelValues(name)
		return
	}
	zoneClaimPreexistingOverlap.WithLabelValues(name).Set(float64(n))
}

type importedClaim struct {
	entry   dnsv1alpha1.ZoneClaimEntry
	serving bool
	created metav1.Time
	source  string
}

// importZoneClaims builds the entries of a claim set from the per-name
// accounting ConfigMaps under setName. A set too big to import whole isn't
// imported at all, so no zone loses its place to truncation.
func (z *ZoneClaims) importZoneClaims(ctx context.Context, setName string) ([]dnsv1alpha1.ZoneClaimEntry, error) {
	var configMaps corev1.ConfigMapList
	if err := z.Accounting.List(ctx, &configMaps, client.InNamespace(z.Namespace)); err != nil {
		return nil, err
	}
	var imported []importedClaim
	for i := range configMaps.Items {
		cm := &configMaps.Items[i]
		name := normalizeDomainName(cm.Name)
		if name != setName && !strings.HasSuffix(name, "."+setName) {
			continue
		}
		if rd, err := registeredDomain(name); err != nil || rd != setName {
			continue
		}
		imported = append(imported, importedClaim{entry: importedZoneClaim(name, cm.Data["owner"]), created: cm.CreationTimestamp, source: cm.Name})
	}
	if len(imported) > z.MaxEntries {
		return nil, fmt.Errorf("%w: %d", errImportTooBig, len(imported))
	}

	servedBy, platform, err := z.servingZones(ctx, setName)
	if err != nil {
		return nil, err
	}
	seeded := map[string]bool{}
	for i := range imported {
		e := imported[i].entry
		if e.OperatorSeeded {
			imported[i].serving = true
			seeded[e.Name] = true
			continue
		}
		imported[i].serving = servedBy[e.Name][importedZoneOwner(*e.Zone)]
	}
	for _, zone := range platform {
		name := normalizeDomainName(zone.Spec.DomainName)
		if seeded[name] {
			continue
		}
		seeded[name] = true
		imported = append(imported, importedClaim{
			entry:   dnsv1alpha1.ZoneClaimEntry{Name: name, OperatorSeeded: true},
			serving: true,
			created: zone.CreationTimestamp,
			source:  name,
		})
	}
	if len(imported) == 0 {
		return nil, nil
	}
	if len(imported) > z.MaxEntries {
		return nil, fmt.Errorf("%w: %d", errImportTooBig, len(imported))
	}

	slices.SortFunc(imported, func(a, b importedClaim) int {
		if a.serving != b.serving {
			if a.serving {
				return -1
			}
			return 1
		}
		if c := a.created.Compare(b.created.Time); c != 0 {
			return c
		}
		return strings.Compare(a.source, b.source)
	})
	entries := make([]dnsv1alpha1.ZoneClaimEntry, len(imported))
	for i := range imported {
		entries[i] = imported[i].entry
	}
	for i := range entries {
		for j := i + 1; j < len(entries); j++ {
			if !imported[i].serving || !imported[j].serving || sameClaimProject(entries[i], entries[j]) ||
				(entries[i].OperatorSeeded && entries[j].OperatorSeeded) {
				continue
			}
			if domainCovers(entries[i].Name, entries[j].Name) || domainCovers(entries[j].Name, entries[i].Name) {
				entries[i].PreexistingOverlap = true
				entries[j].PreexistingOverlap = true
			}
		}
	}
	return entries, nil
}

// servingZones finds the public zones the authoritative cluster serves under
// setName. A shadow is attributed to the upstream zone its namespace was
// mapped from, so a name only counts as served for the zone that serves it. A
// zone in a namespace no upstream maps to was declared on the platform itself.
func (z *ZoneClaims) servingZones(ctx context.Context, setName string) (map[string]map[string]bool, []dnsv1alpha1.DNSZone, error) {
	var zones dnsv1alpha1.DNSZoneList
	if err := z.Accounting.List(ctx, &zones); err != nil {
		return nil, nil, err
	}
	servedBy := map[string]map[string]bool{}
	var platform []dnsv1alpha1.DNSZone
	namespaces := map[string]*corev1.Namespace{}
	for _, zone := range zones.Items {
		if zone.Spec.Visibility == dnsv1alpha1.DNSZoneVisibilityPrivate {
			continue
		}
		name := normalizeDomainName(zone.Spec.DomainName)
		if rd, err := registeredDomain(name); err != nil || rd != setName {
			continue
		}
		ns, ok := namespaces[zone.Namespace]
		if !ok {
			ns = &corev1.Namespace{}
			if err := z.Accounting.Get(ctx, client.ObjectKey{Name: zone.Namespace}, ns); apierrors.IsNotFound(err) {
				ns = nil
			} else if err != nil {
				return nil, nil, err
			}
			namespaces[zone.Namespace] = ns
		}
		owner := mappedNamespaceOwner(ns)
		if owner == nil {
			platform = append(platform, zone)
			continue
		}
		if servedBy[name] == nil {
			servedBy[name] = map[string]bool{}
		}
		servedBy[name][mappedZoneOwner(owner[downstreamclient.UpstreamOwnerClusterNameAnnotation], owner[downstreamclient.UpstreamOwnerNamespaceAnnotation], zone.Name)] = true
	}
	return servedBy, platform, nil
}

// mappedNamespaceOwner returns the upstream owner a namespace was mapped from.
// Namespaces mapped before owner metadata moved to annotations carry it as
// labels.
func mappedNamespaceOwner(ns *corev1.Namespace) map[string]string {
	if ns == nil {
		return nil
	}
	if ns.Annotations[downstreamclient.UpstreamOwnerClusterNameAnnotation] != "" {
		return ns.Annotations
	}
	if ns.Labels[downstreamclient.UpstreamOwnerClusterNameAnnotation] != "" {
		return ns.Labels
	}
	return nil
}

func importedZoneOwner(zone dnsv1alpha1.ZoneClaimZone) string {
	return mappedZoneOwner("cluster-"+strings.ReplaceAll(zone.Cluster, "/", "_"), zone.Namespace, zone.Name)
}

// mappedZoneOwner keys a zone by the cluster annotation a mapped namespace
// carries. Namespaces mapped before cluster names lost their leading slash
// carry an extra "_".
func mappedZoneOwner(clusterAnnotation, namespace, name string) string {
	cluster := strings.TrimPrefix(strings.TrimPrefix(clusterAnnotation, "cluster-"), "_")
	return cluster + "/" + namespace + "/" + name
}

// importedZoneClaim parses an accounting owner, "<cluster>/<namespace>/<zone>".
// An owner that doesn't parse was written by an operator to reserve the name.
func importedZoneClaim(name, owner string) dnsv1alpha1.ZoneClaimEntry {
	parts := strings.Split(zoneOwnerKey(owner), "/")
	if len(parts) != 3 || parts[0] == "" || len(parts[0]) > validation.DNS1123SubdomainMaxLength ||
		len(validation.IsDNS1123Label(parts[1])) > 0 || len(validation.IsDNS1123Subdomain(parts[2])) > 0 {
		return dnsv1alpha1.ZoneClaimEntry{Name: name, OperatorSeeded: true}
	}
	return dnsv1alpha1.ZoneClaimEntry{
		Name:    name,
		Project: &dnsv1alpha1.ZoneClaimProject{Name: parts[0]},
		Zone:    &dnsv1alpha1.ZoneClaimZone{Cluster: parts[0], Namespace: parts[1], Name: parts[2]},
	}
}
