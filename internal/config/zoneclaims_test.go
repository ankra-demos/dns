// SPDX-License-Identifier: AGPL-3.0-only

package config

import "testing"

func TestZoneClaimsDefaultToOff(t *testing.T) {
	var c DNSOperator
	SetObjectDefaults_DNSOperator(&c)
	claims := c.Controllers.DNSZoneReplicator.ZoneClaims
	if claims.Enabled {
		t.Error("zone claims are on by default")
	}
	if claims.MaxEntries != 256 {
		t.Errorf("maxEntries defaults to %d, want 256", claims.MaxEntries)
	}
	if err := claims.Validate(); err != nil {
		t.Errorf("the default config is invalid: %v", err)
	}
}

func TestZoneClaimsRefuseACapTheSchemaCannotHold(t *testing.T) {
	for _, n := range []int{0, -1, MaxZoneClaimEntries + 1} {
		if err := (ZoneClaimsConfig{Enabled: true, MaxEntries: n}).Validate(); err == nil {
			t.Errorf("maxEntries %d was accepted", n)
		}
	}
	if err := (ZoneClaimsConfig{Enabled: true, MaxEntries: MaxZoneClaimEntries}).Validate(); err != nil {
		t.Errorf("maxEntries %d was refused: %v", MaxZoneClaimEntries, err)
	}
}

func TestZoneClaimsIgnoreTheCapWhileOff(t *testing.T) {
	if err := (ZoneClaimsConfig{MaxEntries: MaxZoneClaimEntries + 1}).Validate(); err != nil {
		t.Errorf("a disabled config was refused: %v", err)
	}
}
