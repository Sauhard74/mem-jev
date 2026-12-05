package config

import "testing"

func loadDevelopment(t *testing.T) {
	t.Helper()
	clearKnownEnvironment(t)
	t.Setenv("MEMJEV_ENVIRONMENT", "development")
	t.Setenv("MEMJEV_ADAPTER_MODE", "memory")
	t.Setenv("MEMJEV_LISTEN_ADDR", "127.0.0.1:0")
	t.Setenv("MEMJEV_CREDENTIALS_FILE", "/tmp/credentials.json")
}

func TestRequireTrustForPromotionDefaultsOffAndParses(t *testing.T) {
	loadDevelopment(t)
	got, err := Load()
	if err != nil || got.RequireTrustForPromotion {
		t.Fatalf("default = %v, %v", got.RequireTrustForPromotion, err)
	}
	t.Setenv("MEMJEV_REQUIRE_TRUST_FOR_PROMOTION", "true")
	if got, err = Load(); err != nil || !got.RequireTrustForPromotion {
		t.Fatalf("true = %v, %v", got.RequireTrustForPromotion, err)
	}
	t.Setenv("MEMJEV_REQUIRE_TRUST_FOR_PROMOTION", "maybe")
	if _, err = Load(); err == nil {
		t.Fatal("invalid value accepted")
	}
}
