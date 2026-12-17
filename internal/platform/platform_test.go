package platform

import (
	"context"
	"testing"
)

func TestInitTracing(t *testing.T) {
	ctx := context.Background()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	shutdown, err := InitTracing(ctx, "test")
	if err != nil {
		t.Fatalf("no-op tracing: %v", err)
	}
	_ = shutdown(ctx)

	// The exporter connects lazily, so this only checks the SDK wiring
	// (resource merging is a classic source of startup failures).
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	shutdown, err = InitTracing(ctx, "test")
	if err != nil {
		t.Fatalf("otlp tracing: %v", err)
	}
	_ = shutdown(ctx)
}

func TestEnv(t *testing.T) {
	t.Setenv("COURIER_TEST_VAR", "")
	if Env("COURIER_TEST_VAR", "d") != "d" {
		t.Fatal("empty value should fall back to the default")
	}
	t.Setenv("COURIER_TEST_VAR", "x")
	if Env("COURIER_TEST_VAR", "d") != "x" {
		t.Fatal("set value ignored")
	}
}
