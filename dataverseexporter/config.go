package dataverseexporter

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

const (
	// DefaultIngressEndpoint is the Dataverse ingress upload API.
	DefaultIngressEndpoint = "https://console.redhat.com/api/ingress/v1/upload"

	// DefaultMaxPayloadSize matches the ingress 100 MiB payload cap.
	DefaultMaxPayloadSize = 100 * 1024 * 1024
)

// Config holds the user-facing configuration for the dataverse exporter.
//
//	exporters:
//	  dataverse:
//	    endpoint: https://console.redhat.com/api/ingress/v1/upload
//	    service_id: ols # required — no default; omitting it fails validation
//	    archive_path_prefix: agentic-v1/
//	    tls:
//	      ca_file: /etc/certs/trusted-ca/ca-bundle.crt
//	    sending_queue:
//	      enabled: true # optional: false removes the queue entirely
//	      sizer: bytes
//	      queue_size: 33554432
//	      num_consumers: 1
//	      batch:
//	        sizer: bytes
//	        min_size: 4194304
//	        max_size: 4194304
//	        flush_timeout: 5m
//	    retry_on_failure:
//	      enabled: true
//	      initial_interval: 30s
//	      max_interval: 5m
//	      max_elapsed_time: 1h
type Config struct {
	confighttp.ClientConfig `mapstructure:",squash"` // endpoint, timeout, proxy_url, tls

	ServiceID         string `mapstructure:"service_id"`
	ArchivePathPrefix string `mapstructure:"archive_path_prefix"`
	MaxPayloadSize    int64  `mapstructure:"max_payload_size"`

	RetryConfig configretry.BackOffConfig                                `mapstructure:"retry_on_failure"`
	QueueConfig configoptional.Optional[exporterhelper.QueueBatchConfig] `mapstructure:"sending_queue"`
}

var _ component.Config = (*Config)(nil)

var (
	// validServiceIDs is the closed set of service IDs the ingress
	// accepts; anything else cannot upload, so it fails fast at validation.
	validServiceIDs = map[string]bool{"ols": true, "rhos-lightspeed": true}
)

func (c *Config) Validate() error {
	if c.Endpoint == "" {
		return fmt.Errorf("endpoint must not be empty")
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" {
		return fmt.Errorf("endpoint %q must be an absolute URL", c.Endpoint)
	}
	if u.Scheme != "https" {
		return fmt.Errorf("endpoint %q must use https", c.Endpoint)
	}
	if c.TLS.InsecureSkipVerify {
		return fmt.Errorf("tls.insecure_skip_verify must not be enabled")
	}
	if strings.TrimSpace(c.ServiceID) == "" || !validServiceIDs[c.ServiceID] {
		return fmt.Errorf("service_id %q must be one of: ols, rhos-lightspeed", c.ServiceID)
	}
	if c.ArchivePathPrefix != "" {
		if !strings.HasSuffix(c.ArchivePathPrefix, "/") || strings.HasPrefix(c.ArchivePathPrefix, "/") ||
			strings.Contains(c.ArchivePathPrefix, "..") {
			return fmt.Errorf("archive_path_prefix %q must be a relative path ending in / with no '..' segments", c.ArchivePathPrefix)
		}
	}
	if c.MaxPayloadSize <= 0 {
		return fmt.Errorf("max_payload_size must be positive")
	}
	if c.MaxPayloadSize > DefaultMaxPayloadSize {
		return fmt.Errorf("max_payload_size %d exceeds the ingress cap of %d bytes (100 MiB)", c.MaxPayloadSize, DefaultMaxPayloadSize)
	}
	return nil
}

func createDefaultConfig() component.Config {
	// Spec rule 5 (what/dataverse-exporter.md): defaults equal the reference
	// configuration, except service_id — it is required and has no default,
	// so a deployment that omits it fails validation instead of silently
	// selecting the wrong service (e.g. "ols" in a rhos-lightspeed cluster).
	retry := configretry.NewDefaultBackOffConfig()
	// A zero Multiplier pins every retry at InitialInterval (backoff v7
	// resets currentInterval to InitialInterval once it drops to 0), so the
	// upstream multiplier and randomization are kept and only the rule-5
	// durations are overridden: 30 s / 5 min / 1 h.
	retry.InitialInterval = 30 * time.Second
	retry.MaxInterval = 5 * time.Minute
	retry.MaxElapsedTime = time.Hour
	return &Config{
		ClientConfig: confighttp.ClientConfig{
			Endpoint: DefaultIngressEndpoint,
			Timeout:  60 * time.Second,
			TLS: configtls.ClientConfig{
				Config: configtls.Config{
					MinVersion: "1.2",
					CAFile:     "/etc/certs/trusted-ca/ca-bundle.crt",
				},
			},
		},
		ServiceID:         "",
		ArchivePathPrefix: "agentic-v1/",
		MaxPayloadSize:    DefaultMaxPayloadSize,
		// Spec rule 5 (what/dataverse-exporter.md): 32 MiB bytes-sized
		// queue with one consumer, 4 MiB byte batches flushed at 5 minutes,
		// and a 30 s / 5 min / 1 h retry budget.
		RetryConfig: retry,
		QueueConfig: configoptional.Some(exporterhelper.QueueBatchConfig{
			Sizer:        exporterhelper.RequestSizerTypeBytes,
			QueueSize:    32 * 1024 * 1024,
			NumConsumers: 1,
			Batch: configoptional.Some(exporterhelper.BatchConfig{
				Sizer:        exporterhelper.RequestSizerTypeBytes,
				MinSize:      4 * 1024 * 1024,
				MaxSize:      4 * 1024 * 1024,
				FlushTimeout: 5 * time.Minute,
			}),
		}),
	}
}
