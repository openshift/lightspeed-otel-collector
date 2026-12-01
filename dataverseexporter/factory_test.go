package dataverseexporter

import (
	"context"
	"reflect"
	"testing"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter/exportertest"
)

func TestNewFactoryType(t *testing.T) {
	if got := NewFactory().Type(); got != Type {
		t.Errorf("NewFactory().Type() = %q, want %q", got, Type)
	}
}

func TestNewFactoryDefaultConfig(t *testing.T) {
	got := NewFactory().CreateDefaultConfig()
	want := createDefaultConfig()
	if _, ok := got.(*Config); !ok {
		t.Fatalf("CreateDefaultConfig returned %T, want *Config", got)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CreateDefaultConfig() = %+v, want %+v", got, want)
	}
}

func TestNewFactoryTracesStability(t *testing.T) {
	if got := NewFactory().TracesStability(); got != component.StabilityLevelDevelopment {
		t.Errorf("TracesStability() = %v, want %v", got, component.StabilityLevelDevelopment)
	}
}

// TestCreateTracesExporter exercises the real factory path (the one the
// Collector binary runs at startup): with Phase A there are no credentials,
// so creation must succeed with nop settings.
func TestCreateTracesExporter(t *testing.T) {
	set := exportertest.NewNopSettings(Type)
	cfg := createDefaultConfig().(*Config)
	cfg.ServiceID = "ols" // required key: the default is deliberately empty
	exp, err := NewFactory().CreateTraces(context.Background(), set, cfg)
	if err != nil {
		t.Fatalf("CreateTraces() = %v, want nil", err)
	}
	if exp == nil {
		t.Fatal("CreateTraces() returned nil exporter")
	}
}
