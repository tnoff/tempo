package oci

import (
	"flag"
	"fmt"
	"strings"

	"github.com/grafana/tempo/pkg/util"
)

const (
	// ProviderResourcePrincipal signs requests with the pod's OCI resource principal (RPST 2.2). It is the default.
	ProviderResourcePrincipal = "resource-principal"
	// ProviderInstancePrincipal signs requests with the instance principal of the host.
	ProviderInstancePrincipal = "instance-principal"
	// ProviderConfigFile signs requests with the user in the standard OCI config file or environment.
	ProviderConfigFile = "config-file"

	// DefaultPartSize is the size of every part of a multipart upload but the last. OCI requires at least 10 MiB.
	DefaultPartSize uint64 = 16 * 1024 * 1024
	// MinPartSize is the smallest part size OCI Object Storage accepts for a part that is not the last.
	MinPartSize uint64 = 10 * 1024 * 1024
)

// Config is the configuration of the OCI Object Storage backend.
type Config struct {
	// Bucket is the name of the bucket that holds the blocks.
	Bucket string `yaml:"bucket"`
	// Region is the OCI region of the bucket, for example us-sanjose-1. For the resource principal it overrides
	// OCI_RESOURCE_PRINCIPAL_REGION.
	Region string `yaml:"region"`
	// Namespace is the Object Storage namespace (the tenancy namespace). When it is empty it is looked up with a
	// GetNamespace call, which a policy scoped to one bucket does not allow, so set it in that case.
	Namespace string `yaml:"namespace"`
	// Provider selects how requests are signed: resource-principal (default), instance-principal or config-file.
	Provider string `yaml:"provider"`
	// Prefix is prepended to every object name.
	Prefix string `yaml:"prefix"`
	// PartSize is the size of the parts of a multipart upload, in bytes.
	PartSize uint64 `yaml:"part_size"`
}

func (cfg *Config) RegisterFlagsAndApplyDefaults(prefix string, f *flag.FlagSet) {
	f.StringVar(&cfg.Bucket, util.PrefixConfig(prefix, "oci.bucket"), "", "OCI Object Storage bucket to store blocks in.")
	f.StringVar(&cfg.Region, util.PrefixConfig(prefix, "oci.region"), "", "OCI region of the bucket, for example us-sanjose-1.")
	f.StringVar(&cfg.Namespace, util.PrefixConfig(prefix, "oci.namespace"), "", "OCI Object Storage namespace. When empty it is looked up, which needs a GetNamespace grant.")
	f.StringVar(&cfg.Provider, util.PrefixConfig(prefix, "oci.provider"), ProviderResourcePrincipal, "How requests are signed: resource-principal, instance-principal or config-file.")
	f.StringVar(&cfg.Prefix, util.PrefixConfig(prefix, "oci.prefix"), "", "OCI bucket prefix to store blocks in.")
	cfg.PartSize = DefaultPartSize
}

// Validate checks the settings that do not need a connection.
func (cfg *Config) Validate() error {
	if cfg.Bucket == "" {
		return fmt.Errorf("the OCI bucket name must be set")
	}
	switch strings.ToLower(cfg.Provider) {
	case "", ProviderResourcePrincipal, ProviderInstancePrincipal, ProviderConfigFile:
	default:
		return fmt.Errorf("unsupported OCI provider %q, expected %s, %s or %s", cfg.Provider, ProviderResourcePrincipal, ProviderInstancePrincipal, ProviderConfigFile)
	}
	if cfg.PartSize != 0 && cfg.PartSize < MinPartSize {
		return fmt.Errorf("the OCI part size must be at least %d bytes", MinPartSize)
	}
	return nil
}

func (cfg *Config) PathMatches(other *Config) bool {
	return cfg.Bucket == other.Bucket && cfg.Namespace == other.Namespace && cfg.Prefix == other.Prefix
}
