package callback

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestSign_EmptySecretReturnsEmpty(t *testing.T) {
	if got := Sign("", []byte("anything")); got != "" {
		t.Fatalf("expected empty, got %q", got)
	}
}

func TestSign_KnownVector(t *testing.T) {
	mac := hmac.New(sha256.New, []byte("key"))
	mac.Write([]byte("hello world"))
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if got := Sign("key", []byte("hello world")); got != want {
		t.Fatalf("Sign mismatch:\n got %q\nwant %q", got, want)
	}
}

func TestSign_DifferentBodiesProduceDifferentSigs(t *testing.T) {
	a := Sign("key", []byte("body-a"))
	b := Sign("key", []byte("body-b"))
	if a == b {
		t.Fatalf("expected different sigs, got %q == %q", a, b)
	}
	if a == "" || b == "" {
		t.Fatalf("expected non-empty sigs, got %q / %q", a, b)
	}
}
