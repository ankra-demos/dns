// SPDX-License-Identifier: AGPL-3.0-only

package controller

import (
	"fmt"

	"github.com/weppos/publicsuffix-go/publicsuffix"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	dnsv1alpha1 "go.miloapis.com/dns/api/v1alpha1"
)

// Private-section suffixes are registered by their owners, so honoring them
// would refuse zones under names like github.io and let a list update move
// claim set boundaries.
var icannSuffixesOnly = &publicsuffix.FindOptions{IgnorePrivate: true, DefaultRule: publicsuffix.DefaultRule}

// registeredDomain returns the ICANN public suffix plus one label, which names
// the claim set that holds every claim name could conflict with.
func registeredDomain(name string) (string, error) {
	name = normalizeDomainName(name)
	rd, err := publicsuffix.DomainFromListWithOptions(publicsuffix.DefaultList, name, icannSuffixesOnly)
	if err != nil {
		return "", fmt.Errorf("%q has no registered domain: %w", name, err)
	}
	return rd, nil
}

// evaluateZoneClaims derives each entry's state, reason, and blockedBy from
// arrival order. It never reorders entries, and every caller that passes the
// same entries gets the same result. since is stamped on entries whose state
// changes.
func evaluateZoneClaims(entries []dnsv1alpha1.ZoneClaimEntry, now metav1.Time) []dnsv1alpha1.ZoneClaimEntry {
	out := make([]dnsv1alpha1.ZoneClaimEntry, len(entries))
	var blockers []dnsv1alpha1.ZoneClaimEntry
	for i, e := range entries {
		prev := e.State
		e.State, e.Reason, e.BlockedBy = verdict(e, blockers)
		if e.State != dnsv1alpha1.ZoneClaimContested {
			blockers = append(blockers, e)
		}
		if e.State != prev {
			e.Since = now
		}
		out[i] = e
	}
	return out
}

func verdict(e dnsv1alpha1.ZoneClaimEntry, blockers []dnsv1alpha1.ZoneClaimEntry) (dnsv1alpha1.ZoneClaimState, dnsv1alpha1.ZoneClaimReason, string) {
	if e.OperatorSeeded {
		return dnsv1alpha1.ZoneClaimReserved, "", ""
	}
	for _, b := range blockers {
		if b.State == dnsv1alpha1.ZoneClaimActive && b.Name == e.Name && sameClaimProject(b, e) {
			return dnsv1alpha1.ZoneClaimContested, dnsv1alpha1.ZoneClaimDuplicateZoneInProject, ""
		}
	}
	for _, b := range blockers {
		if sameClaimProject(b, e) || (b.PreexistingOverlap && e.PreexistingOverlap) {
			continue
		}
		switch {
		case b.Name == e.Name:
			return dnsv1alpha1.ZoneClaimContested, dnsv1alpha1.ZoneClaimClaimedByAnotherProject, b.Name
		case domainCovers(b.Name, e.Name):
			return dnsv1alpha1.ZoneClaimContested, dnsv1alpha1.ZoneClaimParentClaimedByAnotherProject, b.Name
		case domainCovers(e.Name, b.Name):
			return dnsv1alpha1.ZoneClaimContested, dnsv1alpha1.ZoneClaimChildClaimedByAnotherProject, b.Name
		}
	}
	if e.Zone == nil {
		return dnsv1alpha1.ZoneClaimReserved, "", ""
	}
	return dnsv1alpha1.ZoneClaimActive, "", ""
}

// sameClaimProject is false whenever either entry is operator-seeded, so a
// seeded entry blocks every project.
func sameClaimProject(a, b dnsv1alpha1.ZoneClaimEntry) bool {
	return a.Project != nil && b.Project != nil && a.Project.Name == b.Project.Name
}
