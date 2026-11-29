// Package secrets encrypts endpoint signing secrets at rest and generates
// random tokens.
//
// Signing secrets cannot be hashed: the worker needs the plaintext to compute
// HMAC signatures. They are therefore encrypted with AES-256-GCM using a key
// supplied through the environment, so a database dump alone does not reveal
// them. The row ID is used as additional authenticated data (AAD), so a
// ciphertext copied into another endpoint's row fails to decrypt.
package secrets

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
)

// ErrDecrypt is returned when a ciphertext cannot be authenticated.
var ErrDecrypt = errors.New("secrets: decryption failed")

// Cipher encrypts and decrypts small secrets.
type Cipher struct {
	aead    cipher.AEAD
	version int16
}

// NewCipher returns a Cipher for a 32-byte AES-256 key. version is stored next
// to each ciphertext so keys can be rotated later.
func NewCipher(key []byte, version int16) (*Cipher, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("secrets: key must be 32 bytes, got %d", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("secrets: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("secrets: %w", err)
	}
	return &Cipher{aead: aead, version: version}, nil
}

// Version is the key version written alongside new ciphertexts.
func (c *Cipher) Version() int16 { return c.version }

// Encrypt returns nonce || ciphertext || tag.
func (c *Cipher) Encrypt(plaintext, aad []byte) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("secrets: nonce: %w", err)
	}
	return c.aead.Seal(nonce, nonce, plaintext, aad), nil
}

// Decrypt authenticates and decrypts a value produced by Encrypt.
func (c *Cipher) Decrypt(ciphertext []byte, version int16, aad []byte) ([]byte, error) {
	if version != c.version {
		return nil, fmt.Errorf("secrets: unknown key version %d", version)
	}
	ns := c.aead.NonceSize()
	if len(ciphertext) < ns+c.aead.Overhead() {
		return nil, ErrDecrypt
	}
	pt, err := c.aead.Open(nil, ciphertext[:ns], ciphertext[ns:], aad)
	if err != nil {
		return nil, ErrDecrypt
	}
	return pt, nil
}

// Token returns prefix followed by n random bytes, base64url-encoded.
func Token(prefix string, n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("secrets: random: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(b), nil
}
