// Package secret provides authenticated encryption for at-rest secrets like
// per-task callback signing keys. Plaintext stays in memory only; storage
// layers persist Seal'd ciphertext.
package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
)

// ErrNoSealer indicates the caller asked to seal/open but no Sealer was
// configured. Storage layers should treat this as a configuration error,
// not a per-row failure.
var ErrNoSealer = errors.New("secret: no sealer configured")

// Sealer encrypts and decrypts short opaque blobs (callback secrets). The
// ciphertext is opaque base64; callers should not assume an internal layout.
type Sealer interface {
	Seal(plaintext []byte) (string, error)
	Open(ciphertext string) ([]byte, error)
}

// AESGCM is a 12-byte-nonce AES-GCM Sealer. Output format is
// base64(nonce || ciphertext || tag) — std encoding, padded.
type AESGCM struct {
	aead cipher.AEAD
}

// NewAESGCM returns a Sealer that uses key for AES-GCM. Key must be 16, 24,
// or 32 bytes long; pick 32 for AES-256 unless you have a reason otherwise.
func NewAESGCM(key []byte) (*AESGCM, error) {
	switch len(key) {
	case 16, 24, 32:
	default:
		return nil, fmt.Errorf("secret: aes key must be 16/24/32 bytes, got %d", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("secret: new cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("secret: new gcm: %w", err)
	}
	return &AESGCM{aead: aead}, nil
}

// Seal returns base64(nonce || ciphertext || tag). The empty string maps to
// the empty string so optional secrets stay round-trippable without a special
// case at every call site.
func (s *AESGCM) Seal(plaintext []byte) (string, error) {
	if len(plaintext) == 0 {
		return "", nil
	}
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("secret: read nonce: %w", err)
	}
	ct := s.aead.Seal(nil, nonce, plaintext, nil)
	out := make([]byte, 0, len(nonce)+len(ct))
	out = append(out, nonce...)
	out = append(out, ct...)
	return base64.StdEncoding.EncodeToString(out), nil
}

// Open reverses Seal. Empty input returns empty plaintext — symmetric with
// Seal's empty-input contract.
func (s *AESGCM) Open(ciphertext string) ([]byte, error) {
	if ciphertext == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(ciphertext)
	if err != nil {
		return nil, fmt.Errorf("secret: base64 decode: %w", err)
	}
	nonceSize := s.aead.NonceSize()
	if len(raw) < nonceSize+s.aead.Overhead() {
		return nil, fmt.Errorf("secret: ciphertext too short")
	}
	nonce, body := raw[:nonceSize], raw[nonceSize:]
	plaintext, err := s.aead.Open(nil, nonce, body, nil)
	if err != nil {
		return nil, fmt.Errorf("secret: open: %w", err)
	}
	return plaintext, nil
}

// NoopSealer leaves callback secrets in plaintext. Used in dev/test when no
// IMAGE2_SECRET_KEY is provided. Production deployments must configure a
// real key — the wiring layer is responsible for refusing to start without
// one if encryption is mandatory.
type NoopSealer struct{}

func (NoopSealer) Seal(plaintext []byte) (string, error) { return string(plaintext), nil }
func (NoopSealer) Open(ciphertext string) ([]byte, error) {
	return []byte(ciphertext), nil
}
