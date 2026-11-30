// SPDX-License-Identifier: AGPL-3.0-only

package serving

import (
	"testing"

	"go.miloapis.com/dns/internal/internaldns/model"
)

func podNameEnv(value string) func(string) string {
	return func(name string) string {
		if name == "POD_NAME" {
			return value
		}
		return ""
	}
}

func TestResolveMemberIDFromPodOrdinal(t *testing.T) {
	c := Config{MemberIDFrom: &MemberIDSource{Env: "POD_NAME", Prefix: "node-east-"}}
	c.Render.NodeDNSDist.Backends = []model.Backend{{Address: "::1", Port: 5300}, {MemberID: "other", Address: "::2", Port: 5300}}
	if err := c.ResolveMemberID(podNameEnv("private-dns-node-12")); err != nil {
		t.Fatal(err)
	}
	if c.MemberID != "node-east-12" || c.ReplicaID != "node-east-12" {
		t.Fatalf("member %q replica %q", c.MemberID, c.ReplicaID)
	}
	if c.Render.NodeDNSDist.Backends[0].MemberID != "node-east-12" || c.Render.NodeDNSDist.Backends[1].MemberID != "other" {
		t.Fatalf("backends %#v", c.Render.NodeDNSDist.Backends)
	}

	for name, tc := range map[string]struct {
		config Config
		pod    string
	}{
		"both set":     {Config{MemberID: "x", MemberIDFrom: &MemberIDSource{Env: "POD_NAME", Prefix: "node-"}}, "pod-0"},
		"no prefix":    {Config{MemberIDFrom: &MemberIDSource{Env: "POD_NAME"}}, "pod-0"},
		"unset env":    {Config{MemberIDFrom: &MemberIDSource{Env: "POD_NAME", Prefix: "node-"}}, ""},
		"no ordinal":   {Config{MemberIDFrom: &MemberIDSource{Env: "POD_NAME", Prefix: "node-"}}, "pod-abc"},
		"leading zero": {Config{MemberIDFrom: &MemberIDSource{Env: "POD_NAME", Prefix: "node-"}}, "pod-01"},
		"no separator": {Config{MemberIDFrom: &MemberIDSource{Env: "POD_NAME", Prefix: "node-"}}, "pod"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := tc.config.ResolveMemberID(podNameEnv(tc.pod)); err == nil {
				t.Fatalf("resolved %q", tc.config.MemberID)
			}
		})
	}
}

func TestResolveMemberIDFromMemberSlot(t *testing.T) {
	source := MemberIDSource{Env: "POD_NAME", TrimPrefix: "private-dns-node-", Prefix: "node-us-east-1-"}
	for pod, want := range map[string]string{
		"private-dns-node-pdns-ha-07-control-plane-a": "node-us-east-1-pdns-ha-07-control-plane-a",
		"private-dns-node-pdns-ha-07-control-plane-b": "node-us-east-1-pdns-ha-07-control-plane-b",
		"private-dns-node-7-a":                        "node-us-east-1-7-a",
	} {
		t.Run(pod, func(t *testing.T) {
			c := Config{MemberIDFrom: &source}
			c.Render.NodeDNSDist.Backends = []model.Backend{{Address: "::1", Port: 5300}}
			if err := c.ResolveMemberID(podNameEnv(pod)); err != nil {
				t.Fatal(err)
			}
			if c.MemberID != want || c.ReplicaID != want || c.Render.NodeDNSDist.Backends[0].MemberID != want {
				t.Fatalf("member %q replica %q backend %q, want %q", c.MemberID, c.ReplicaID, c.Render.NodeDNSDist.Backends[0].MemberID, want)
			}
		})
	}

	for name, pod := range map[string]string{
		"unset env":          "",
		"ordinal":            "private-dns-node-0",
		"third letter":       "private-dns-node-h-c",
		"no letter":          "private-dns-node-h",
		"letter only":        "private-dns-node-a",
		"no host":            "private-dns-node--a",
		"host ends in dash":  "private-dns-node-h--a",
		"upper case host":    "private-dns-node-H-a",
		"dotted host":        "private-dns-node-h.internal-a",
		"text after letter":  "private-dns-node-h-a-0",
		"generated name":     "private-dns-node-ds-fmtzt",
		"other name prefix":  "dns-node-h-a",
		"prefix not leading": "x-private-dns-node-h-a",
	} {
		t.Run(name, func(t *testing.T) {
			c := Config{MemberIDFrom: &source}
			if err := c.ResolveMemberID(podNameEnv(pod)); err == nil {
				t.Fatalf("resolved %q from %q", c.MemberID, pod)
			}
		})
	}
}
