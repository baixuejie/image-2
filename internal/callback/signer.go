package callback

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// Sign returns "sha256=" + hex(hmac_sha256(secret, body)).
// When secret is empty, Sign returns "" so callers can omit the
// X-Signature header entirely for callbacks that opted out of signing.
func Sign(secret string, body []byte) string {
	if secret == "" {
		return ""
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
