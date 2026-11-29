package config

import (
	"fmt"

	multiclusterproviders "go.miloapis.com/milo/pkg/multicluster-runtime"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	ctrl "sigs.k8s.io/controller-runtime"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:defaulter-gen=true

type DNSOperator struct {
	metav1.TypeMeta `json:",inline"`

	Discovery DiscoveryConfig `json:"discovery"`

	DownstreamResourceManagement DownstreamResourceManagementConfig `json:"downstreamResourceManagement"`

	Controllers ControllersConfig `json:"controllers"`
}

// +k8s:deepcopy-gen=true
type ControllersConfig struct {
	DNSRecordSetPowerDNS DNSRecordSetPowerDNSControllerConfig `json:"dnsRecordSetPowerDNS"`

	DNSZoneReplicator DNSZoneReplicatorControllerConfig `json:"dnsZoneReplicator"`
}

// DNSZoneReplicatorControllerConfig tunes the controller that admits DNSZones
// and mirrors them into the authoritative cluster.
// +k8s:deepcopy-gen=true
type DNSZoneReplicatorControllerConfig struct {
	ZoneClaims ZoneClaimsConfig `json:"zoneClaims"`
}

// ZoneClaimsConfig controls admission through claim sets, which refuse a zone
// for the same name as, a parent of, or a child of another project's zone.
// +k8s:deepcopy-gen=true
type ZoneClaimsConfig struct {
	// Enabled admits zones through claim sets. When false, zones are admitted
	// by exact name only.
	Enabled bool `json:"enabled"`

	// MaxEntries is the most entries one claim set holds, from 1 to 1024.
	//
	// +default=256
	MaxEntries int `json:"maxEntries"`
}

// MaxZoneClaimEntries is the ZoneClaimSet schema's limit on entries.
const MaxZoneClaimEntries = 1024

func (c ZoneClaimsConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.MaxEntries < 1 || c.MaxEntries > MaxZoneClaimEntries {
		return fmt.Errorf("controllers.dnsZoneReplicator.zoneClaims.maxEntries must be from 1 to %d, got %d", MaxZoneClaimEntries, c.MaxEntries)
	}
	return nil
}

// DNSRecordSetPowerDNSControllerConfig tunes the controller that programs
// DNSRecordSets into PowerDNS.
// +k8s:deepcopy-gen=true
type DNSRecordSetPowerDNSControllerConfig struct {
	// MaxConcurrentReconciles is the maximum number of DNSRecordSets programmed
	// into PowerDNS at once.
	//
	// PowerDNS runs with lmdb-shards=1 and admits a single writer, so this is
	// kept modest: it exists so one large record set cannot block every other
	// zone behind it, not to parallelise writes.
	//
	// +default=4
	MaxConcurrentReconciles int `json:"maxConcurrentReconciles"`

	// RateLimiterBaseDelay is the base delay for the exponential failure rate limiter.
	//
	// +default="1s"
	RateLimiterBaseDelay *metav1.Duration `json:"rateLimiterBaseDelay"`

	// RateLimiterMaxDelay is the maximum delay for the exponential failure rate limiter.
	//
	// +default="30s"
	RateLimiterMaxDelay *metav1.Duration `json:"rateLimiterMaxDelay"`
}

// +k8s:deepcopy-gen=true

type DiscoveryConfig struct {
	// Mode is the mode that the operator should use to discover clusters.
	//
	// Defaults to "single"
	Mode multiclusterproviders.Provider `json:"mode"`

	// InternalServiceDiscovery will result in the operator to connect to internal
	// service addresses for projects.
	InternalServiceDiscovery bool `json:"internalServiceDiscovery"`

	// DiscoveryKubeconfigPath is the path to the kubeconfig file to use for
	// project discovery. When not provided, the operator will use the in-cluster
	// config.
	DiscoveryKubeconfigPath string `json:"discoveryKubeconfigPath"`

	// ProjectKubeconfigPath is the path to the kubeconfig file to use as a
	// template when connecting to project control planes. When not provided,
	// the operator will use the in-cluster config.
	ProjectKubeconfigPath string `json:"projectKubeconfigPath"`
}

func (c *DiscoveryConfig) DiscoveryRestConfig() (*rest.Config, error) {
	if c.DiscoveryKubeconfigPath == "" {
		return ctrl.GetConfig()
	}

	return clientcmd.BuildConfigFromFlags("", c.DiscoveryKubeconfigPath)
}

func (c *DiscoveryConfig) ProjectRestConfig() (*rest.Config, error) {
	if c.ProjectKubeconfigPath == "" {
		return ctrl.GetConfig()
	}

	return clientcmd.BuildConfigFromFlags("", c.ProjectKubeconfigPath)
}

// +k8s:deepcopy-gen=true

type DownstreamResourceManagementConfig struct {
	// DNSZoneAccountingNamespace is the namespace where the DNSZone accounting is performed.
	//
	// +default="datum-downstream-dnszone-accounting"
	DNSZoneAccountingNamespace string `json:"dnsZoneAccountingNamespace"`

	// KubeconfigPath is the path to the kubeconfig file to use when managing
	// downstream resources. When not provided, the operator will use the
	// in-cluster config.
	KubeconfigPath string `json:"kubeconfigPath"`
}

func (c *DownstreamResourceManagementConfig) RestConfig() (*rest.Config, error) {
	if c.KubeconfigPath == "" {
		return ctrl.GetConfig()
	}

	return clientcmd.BuildConfigFromFlags("", c.KubeconfigPath)
}
