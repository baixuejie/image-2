package secret

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"testing"
)

func TestAESGCM_RoundTrip(t *testing.T) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("seed key: %v", err)
	}
	s, err := NewAESGCM(key)
	if err != nil {
		t.Fatalf("new aesgcm: %v", err)
	}
	plaintext := []byte("super-secret-callback-hmac-key")
	ct, err := s.Seal(plaintext)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if ct == string(plaintext) {
		t.Fatalf("ciphertext equals plaintext — encryption did not run")
	}
	got, err := s.Open(ct)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("plaintext mismatch: got %q want %q", got, plaintext)
	}
}

func TestAESGCM_EmptyRoundTrip(t *testing.T) {
	key := make([]byte, 32)
	s, _ := NewAESGCM(key)
	ct, err := s.Seal(nil)
	if err != nil {
		t.Fatalf("seal empty: %v", err)
	}
	if ct != "" {
		t.Fatalf("empty plaintext should map to empty ciphertext, got %q", ct)
	}
	got, err := s.Open("")
	if err != nil {
		t.Fatalf("open empty: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("empty ciphertext should map to empty plaintext, got %q", got)
	}
}

func TestAESGCM_NoncesDiffer(t *testing.T) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("seed: %v", err)
	}
	s, _ := NewAESGCM(key)
	pt := []byte("same input")
	a, _ := s.Seal(pt)
	b, _ := s.Seal(pt)
	if a == b {
		t.Fatalf("two seals of identical plaintext must produce different ciphertexts (random nonce); both = %q", a)
	}
}

func TestAESGCM_TamperedCiphertextRejected(t *testing.T) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("seed: %v", err)
	}
	s, _ := NewAESGCM(key)
	ct, err := s.Seal([]byte("payload"))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	// Decode, flip a tag byte, re-encode. Flipping the base64 itself can
	// land on the same byte after decode; round-tripping makes the tamper
	// deterministic.
	raw, err := base64.StdEncoding.DecodeString(ct)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	raw[len(raw)-1] ^= 0xFF
	tampered := base64.StdEncoding.EncodeToString(raw)
	if _, err := s.Open(tampered); err == nil {
		t.Fatalf("expected error on tampered ciphertext, got nil")
	}
}

func TestAESGCM_RejectsBadKeyLength(t *testing.T) {
	for _, l := range []int{0, 1, 8, 15, 17, 33, 64} {
		_, err := NewAESGCM(make([]byte, l))
		if err == nil {
			t.Errorf("len %d: expected error, got nil", l)
		}
	}
}

func TestAESGCM_OpenRejectsGarbage(t *testing.T) {
	key := make([]byte, 32)
	s, _ := NewAESGCM(key)
	if _, err := s.Open("!!!not-base64!!!"); err == nil {
		t.Fatalf("non-base64 should fail decoding")
	}
	if _, err := s.Open("YWFh"); err == nil {
		t.Fatalf("ciphertext too short should fail")
	}
}

func TestNoopSealer_Passthrough(t *testing.T) {
	var s NoopSealer
	out, err := s.Seal([]byte("plain"))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if out != "plain" {
		t.Errorf("noop seal mismatch: %q", out)
	}
	pt, err := s.Open("plain")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if string(pt) != "plain" {
		t.Errorf("noop open mismatch: %q", pt)
	}
}
