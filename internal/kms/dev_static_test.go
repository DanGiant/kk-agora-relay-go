package kms

import (
	"encoding/hex"
	"testing"
)

func TestDeriveDevStaticMaterialStable(t *testing.T) {
	key, salt := DeriveDevStaticMaterial("poc-probe")
	if key != "dev-channel-key-poc-probe" {
		t.Fatalf("key=%q", key)
	}
	raw, err := hex.DecodeString(salt)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 32 {
		t.Fatalf("salt len=%d", len(raw))
	}
	key2, salt2 := DeriveDevStaticMaterial("poc-probe")
	if key != key2 || salt != salt2 {
		t.Fatal("derive not stable")
	}
}
