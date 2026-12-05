package rhexporter

import (
	"testing"
	"time"

	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

func TestDefaultConfig(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	if cfg.Endpoint != DefaultIngressEndpoint {
		t.Errorf("endpoint = %q, want %q", cfg.Endpoint, DefaultIngressEndpoint)
	}
	if cfg.ServiceID != "" {
		t.Errorf("service_id = %q, want empty: the key is required and has no default", cfg.ServiceID)
	}
	if cfg.ArchivePathPrefix != "agentic-v1/" {
		t.Errorf("archive_path_prefix = %q, want agentic-v1/", cfg.ArchivePathPrefix)
	}
	if cfg.MaxPayloadSize != DefaultMaxPayloadSize {
		t.Errorf("max_payload_size = %d, want %d", cfg.MaxPayloadSize, DefaultMaxPayloadSize)
	}
	if cfg.Timeout != 60*time.Second {
		t.Errorf("timeout = %v, want 60s", cfg.Timeout)
	}
	if cfg.TLS.MinVersion != "1.2" {
		t.Errorf("tls.min_version = %q, want 1.2", cfg.TLS.MinVersion)
	}
	if cfg.TLS.CAFile != "/etc/certs/trusted-ca/ca-bundle.crt" {
		t.Errorf("tls.ca_file = %q, want /etc/certs/trusted-ca/ca-bundle.crt", cfg.TLS.CAFile)
	}
	// The multiplier and randomization must come from the upstream default
	// backoff: a zero multiplier pins every retry at the initial interval.
	upstream := configretry.NewDefaultBackOffConfig()
	if cfg.RetryConfig.Multiplier != upstream.Multiplier {
		t.Errorf("retry multiplier = %v, want upstream default %v", cfg.RetryConfig.Multiplier, upstream.Multiplier)
	}
	if cfg.RetryConfig.RandomizationFactor != upstream.RandomizationFactor {
		t.Errorf("retry randomization_factor = %v, want upstream default %v", cfg.RetryConfig.RandomizationFactor, upstream.RandomizationFactor)
	}
	if !cfg.QueueConfig.HasValue() {
		t.Fatal("sending_queue must be present by default")
	}
	q := cfg.QueueConfig.Get()
	if q.Sizer != exporterhelper.RequestSizerTypeBytes {
		t.Errorf("sending_queue.sizer = %q, want bytes", q.Sizer)
	}
	if q.QueueSize != 32*1024*1024 {
		t.Errorf("sending_queue.queue_size = %d, want 32 MiB", q.QueueSize)
	}
	if q.NumConsumers != 1 {
		t.Errorf("sending_queue.num_consumers = %d, want 1", q.NumConsumers)
	}
	if q.BlockOnOverflow {
		t.Error("sending_queue.block_on_overflow must default to false: " +
			"the queue-full fan-out isolation relies on a non-blocking overflow")
	}
	if !q.Batch.HasValue() {
		t.Fatal("sending_queue.batch must be present by default")
	}
	b := q.Batch.Get()
	if b.Sizer != exporterhelper.RequestSizerTypeBytes {
		t.Errorf("batch.sizer = %q, want bytes", b.Sizer)
	}
	if b.MinSize != 4*1024*1024 || b.MaxSize != 4*1024*1024 {
		t.Errorf("batch sizes = %d/%d, want 4 MiB/4 MiB", b.MinSize, b.MaxSize)
	}
	if b.FlushTimeout != 5*time.Minute {
		t.Errorf("batch.flush_timeout = %v, want 5m", b.FlushTimeout)
	}
	if !cfg.RetryConfig.Enabled || cfg.RetryConfig.InitialInterval != 30*time.Second ||
		cfg.RetryConfig.MaxInterval != 5*time.Minute || cfg.RetryConfig.MaxElapsedTime != time.Hour {
		t.Errorf("retry_on_failure = %+v, want enabled 30s/5m/1h", cfg.RetryConfig)
	}
}

func TestConfigValidate(t *testing.T) {
	valid := func() *Config {
		c := createDefaultConfig().(*Config)
		c.ServiceID = "ols" // required key: the default is deliberately empty
		return c
	}
	cases := []struct {
		name string
		mut  func(*Config)
	}{
		{"empty endpoint", func(c *Config) { c.Endpoint = "" }},
		{"http endpoint", func(c *Config) { c.Endpoint = "http://example.com/upload" }},
		{"relative endpoint", func(c *Config) { c.Endpoint = "not-a-url" }},
		{"insecure skip verify", func(c *Config) { c.TLS.InsecureSkipVerify = true }},
		{"empty service id", func(c *Config) { c.ServiceID = "" }},
		{"unknown service id", func(c *Config) { c.ServiceID = "ols-agentic" }},
		{"path-unsafe service id", func(c *Config) { c.ServiceID = "a/b" }},
		{"colon service id", func(c *Config) { c.ServiceID = "a:b" }},
		{"dotdot service id", func(c *Config) { c.ServiceID = "a..b" }},
		{"prefix missing slash", func(c *Config) { c.ArchivePathPrefix = "agentic-v1" }},
		{"absolute prefix", func(c *Config) { c.ArchivePathPrefix = "/agentic-v1/" }},
		{"dotdot prefix", func(c *Config) { c.ArchivePathPrefix = "../escape/" }},
		{"embedded dotdot", func(c *Config) { c.ArchivePathPrefix = "agentic-v1/../x/" }},
		{"zero payload size", func(c *Config) { c.MaxPayloadSize = 0 }},
		{"negative payload size", func(c *Config) { c.MaxPayloadSize = -1 }},
		{"payload size above cap", func(c *Config) { c.MaxPayloadSize = DefaultMaxPayloadSize + 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := valid()
			tc.mut(c)
			if err := c.Validate(); err == nil {
				t.Errorf("Validate() = nil, want error")
			}
		})
	}
	if err := valid().Validate(); err != nil {
		t.Errorf("valid config Validate() = %v, want nil", err)
	}

	// Additional valid cases: unset prefix is allowed, and both known
	// service IDs must pass the allowlist.
	c := valid()
	c.ArchivePathPrefix = ""
	if err := c.Validate(); err != nil {
		t.Errorf("unset archive_path_prefix Validate() = %v, want nil", err)
	}
	for _, id := range []string{"ols", "rhos-lightspeed"} {
		c := valid()
		c.ServiceID = id
		if err := c.Validate(); err != nil {
			t.Errorf("service_id %q Validate() = %v, want nil", id, err)
		}
	}

	// Documents current behavior: an uppercase-scheme endpoint ("HTTPS://...")
	// is accepted because net/url.Parse normalizes the scheme to lowercase
	// before the https check. If this ever needs to be rejected, Validate must
	// inspect the raw string, not the parsed scheme.
	c = valid()
	c.Endpoint = "HTTPS://example.com/upload"
	if err := c.Validate(); err != nil {
		t.Errorf("uppercase-scheme endpoint Validate() = %v, want nil (url.Parse lowercases the scheme)", err)
	}
}

func TestConfigMapstructureRoundTrip(t *testing.T) {
	in := map[string]any{
		"endpoint":            "https://ingress.example.com/upload",
		"service_id":          "rhos-lightspeed",
		"archive_path_prefix": "agentic-v1/",
		"max_payload_size":    1024,
		"sending_queue":       map[string]any{"queue_size": 100},
		"retry_on_failure":    map[string]any{"enabled": true},
	}
	conf := confmap.NewFromStringMap(in)
	var c Config
	if err := conf.Unmarshal(&c); err != nil {
		t.Fatalf("Unmarshal() = %v, want nil", err)
	}
	if c.Endpoint != "https://ingress.example.com/upload" {
		t.Errorf("endpoint = %q", c.Endpoint)
	}
	if c.ServiceID != "rhos-lightspeed" {
		t.Errorf("service_id = %q", c.ServiceID)
	}
	if c.ArchivePathPrefix != "agentic-v1/" {
		t.Errorf("archive_path_prefix = %q", c.ArchivePathPrefix)
	}
	if c.MaxPayloadSize != 1024 {
		t.Errorf("max_payload_size = %d", c.MaxPayloadSize)
	}
	if !c.QueueConfig.HasValue() {
		t.Error("sending_queue must be present after decode")
	}
	if !c.RetryConfig.Enabled {
		t.Error("retry_on_failure.enabled must decode to true")
	}
	if err := c.Validate(); err != nil {
		t.Errorf("decoded config Validate() = %v, want nil", err)
	}
}

// TestOmittedServiceIDFailsValidation pins the required-key behavior:
// collector config decoding starts from the factory defaults, and since
// the default is empty, a config that omits service_id must fail
// validation instead of silently selecting a service.
func TestOmittedServiceIDFailsValidation(t *testing.T) {
	cm := confmap.NewFromStringMap(map[string]any{
		"endpoint":            "https://ingress.example.com/upload",
		"archive_path_prefix": "agentic-v1/",
	})
	cfg := createDefaultConfig().(*Config)
	if err := cm.Unmarshal(cfg); err != nil {
		t.Fatalf("Unmarshal() = %v, want nil", err)
	}
	if cfg.ServiceID != "" {
		t.Errorf("omitted service_id decoded to %q, want empty", cfg.ServiceID)
	}
	if err := cfg.Validate(); err == nil {
		t.Error("config without service_id must fail validation")
	}
}

// TestSendingQueueEnabledFlag pins the configoptional behavior:
// `enabled` is consumed by Optional.Unmarshal (the queuebatch
// struct has no such field). `enabled: false` removes the
// queue entirely; `enabled: true` keeps it.
func TestSendingQueueEnabledFlag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		want    bool
	}{
		{"enabled true keeps queue", true, true},
		{"enabled false removes queue", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm := confmap.NewFromStringMap(map[string]any{
				"endpoint":      "https://ingress.example.com/upload",
				"service_id":    "ols",
				"sending_queue": map[string]any{"enabled": tc.enabled, "queue_size": 100},
			})
			cfg := createDefaultConfig().(*Config)
			if err := cm.Unmarshal(cfg); err != nil {
				t.Fatalf("Unmarshal() = %v, want nil", err)
			}
			if got := cfg.QueueConfig.HasValue(); got != tc.want {
				t.Errorf("sending_queue present after decode = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHumanBytes(t *testing.T) {
	for _, tc := range []struct {
		in   int64
		want string
	}{
		{0, "0 B"},
		{512, "512 B"},
		{1 << 10, "1 KiB"},
		{(1 << 10) + 512, "1 KiB"},
		{100 << 20, "100 MiB"},
		{1610612736, "1 GiB"},
		{1000000, "976 KiB"},
	} {
		if got := humanBytes(tc.in); got != tc.want {
			t.Errorf("humanBytes(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
