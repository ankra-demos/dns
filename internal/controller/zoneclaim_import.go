// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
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
	entry     dnsv1alpha1.ZoneClaimEntry
	serving   bool
	configMap *corev1.ConfigMap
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
		imported = append(imported, importedClaim{entry: importedZoneClaim(name, cm.Data["owner"]), configMap: cm})
	}
	if len(imported) == 0 {
		return nil, nil
	}
	if len(imported) > z.MaxEntries {
		return nil, fmt.Errorf("%w: %d", errImportTooBig, len(imported))
	}

	var zones dnsv1alpha1.DNSZoneList
	if err := z.Accounting.List(ctx, &zones); err != nil {
		return nil, err
	}
	served := map[string]bool{}
	for _, zone := range zones.Items {
		if zone.Spec.Visibility != dnsv1alpha1.DNSZoneVisibilityPrivate {
			served[normalizeDomainName(zone.Spec.DomainName)] = true
		}
	}
	for i := range imported {
		imported[i].serving = imported[i].entry.OperatorSeeded || served[imported[i].entry.Name]
	}

	slices.SortFunc(imported, func(a, b importedClaim) int {
		if a.serving != b.serving {
			if a.serving {
				return -1
			}
			return 1
		}
		if c := a.configMap.CreationTimestamp.Compare(b.configMap.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(a.configMap.Name, b.configMap.Name)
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
