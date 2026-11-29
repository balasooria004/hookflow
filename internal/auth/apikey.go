package auth

import (
	"crypto/sha256"
	"strings"

	"hookflow/internal/secrets"
)

const (
	apiKeyPrefix      = "hf_"
	apiKeyRandomBytes = 32 // 256 bits of entropy
	apiKeyLength      = len(apiKeyPrefix) + 43
	displayPrefixLen  = len(apiKeyPrefix) + 8
)

// GenerateAPIKey returns a new random API key such as "hf_Xy3...".
// Only its SHA-256 hash is stored; the plaintext is shown to the user once.
func GenerateAPIKey() (string, error) {
	return secrets.Token(apiKeyPrefix, apiKeyRandomBytes)
}

// HashAPIKey returns the SHA-256 digest used for storage and lookup. A fast
// hash is appropriate because the key has 256 bits of entropy and cannot be
// brute-forced; a slow hash (bcrypt) would only add latency to every request.
func HashAPIKey(key string) []byte {
	h := sha256.Sum256([]byte(key))
	return h[:]
}

// APIKeyDisplayPrefix returns the non-secret leading characters shown in
// listings so users can recognize a key.
func APIKeyDisplayPrefix(key string) string {
	if len(key) < displayPrefixLen {
		return key
	}
	return key[:displayPrefixLen]
}

// LooksLikeAPIKey distinguishes API keys from JWTs in the Authorization header.
func LooksLikeAPIKey(s string) bool {
	return strings.HasPrefix(s, apiKeyPrefix) && len(s) == apiKeyLength
}
