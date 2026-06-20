package auth

import (
	"testing"
	"time"
)

func TestValidateRecord_ActiveKey(t *testing.T) {
	rec := &apiKeyRecord{
		ID:       "key1",
		TenantID: "tenant1",
		Scopes:   []string{"read", "write"},
		Revoked:  false,
	}

	claims, err := validateRecord(rec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if claims.TenantID != "tenant1" {
		t.Errorf("TenantID = %q; want tenant1", claims.TenantID)
	}
	if claims.Subject != "tenant1" {
		t.Errorf("Subject = %q; want tenant1", claims.Subject)
	}
	if claims.AuthMethod != "apikey" {
		t.Errorf("AuthMethod = %q; want apikey", claims.AuthMethod)
	}
	if len(claims.Scopes) != 2 {
		t.Errorf("len(Scopes) = %d; want 2", len(claims.Scopes))
	}
}

func TestValidateRecord_RevokedKey(t *testing.T) {
	rec := &apiKeyRecord{
		TenantID: "tenant1",
		Revoked:  true,
	}

	_, err := validateRecord(rec)
	if err != ErrAPIKeyRevoked {
		t.Errorf("err = %v; want ErrAPIKeyRevoked", err)
	}
}

func TestValidateRecord_ExpiredKey(t *testing.T) {
	past := time.Now().Add(-1 * time.Hour)
	rec := &apiKeyRecord{
		TenantID:  "tenant1",
		Revoked:   false,
		ExpiresAt: &past,
	}

	_, err := validateRecord(rec)
	if err != ErrAPIKeyExpired {
		t.Errorf("err = %v; want ErrAPIKeyExpired", err)
	}
}

func TestValidateRecord_FutureExpiry(t *testing.T) {
	future := time.Now().Add(1 * time.Hour)
	rec := &apiKeyRecord{
		TenantID:  "tenant2",
		Revoked:   false,
		ExpiresAt: &future,
		Scopes:    []string{"admin:*"},
	}

	claims, err := validateRecord(rec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if claims.TenantID != "tenant2" {
		t.Errorf("TenantID = %q; want tenant2", claims.TenantID)
	}
}

func TestValidateRecord_NoExpiry(t *testing.T) {
	rec := &apiKeyRecord{
		TenantID:  "tenant3",
		Revoked:   false,
		ExpiresAt: nil,
	}

	claims, err := validateRecord(rec)
	if err != nil {
		t.Fatalf("unexpected error for key with no expiry: %v", err)
	}
	if claims == nil {
		t.Fatal("expected non-nil claims")
	}
}

func TestValidateRecord_RevokedBeatsExpired(t *testing.T) {
	past := time.Now().Add(-1 * time.Hour)
	rec := &apiKeyRecord{
		Revoked:   true,
		ExpiresAt: &past,
	}

	_, err := validateRecord(rec)
	if err != ErrAPIKeyRevoked {
		t.Errorf("err = %v; want ErrAPIKeyRevoked (revoked takes priority over expired)", err)
	}
}
