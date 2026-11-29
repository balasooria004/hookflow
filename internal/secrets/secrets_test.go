package secrets

import (
	"bytes"
	"strings"
	"testing"
)

func newCipher(t *testing.T) *Cipher {
	t.Helper()
	c, err := NewCipher(bytes.Repeat([]byte{7}, 32), 1)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestEncryptDecrypt(t *testing.T) {
	c := newCipher(t)
	secret := []byte("whsec_supersecret")
	aad := []byte("endpoint-1")

	ct, err := c.Encrypt(secret, aad)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(ct, secret) {
		t.Fatal("ciphertext contains plaintext")
	}
	pt, err := c.Decrypt(ct, 1, aad)
	if err != nil || !bytes.Equal(pt, secret) {
		t.Fatalf("Decrypt = %q, %v", pt, err)
	}

	ct2, _ := c.Encrypt(secret, aad)
	if bytes.Equal(ct, ct2) {
		t.Fatal("nonce reuse: identical ciphertexts")
	}
}

func TestDecryptRejectsTampering(t *testing.T) {
	c := newCipher(t)
	ct, _ := c.Encrypt([]byte("secret"), []byte("endpoint-1"))

	flipped := bytes.Clone(ct)
	flipped[len(flipped)-1] ^= 1
	if _, err := c.Decrypt(flipped, 1, []byte("endpoint-1")); err == nil {
		t.Error("tampered ciphertext decrypted")
	}
	if _, err := c.Decrypt(ct, 1, []byte("endpoint-2")); err == nil {
		t.Error("ciphertext moved to another row decrypted")
	}
	if _, err := c.Decrypt(ct, 2, []byte("endpoint-1")); err == nil {
		t.Error("wrong key version accepted")
	}
	if _, err := c.Decrypt(ct[:5], 1, []byte("endpoint-1")); err == nil {
		t.Error("truncated ciphertext accepted")
	}
	other, _ := NewCipher(bytes.Repeat([]byte{8}, 32), 1)
	if _, err := other.Decrypt(ct, 1, []byte("endpoint-1")); err == nil {
		t.Error("decrypted with the wrong key")
	}
}

func TestNewCipherKeyLength(t *testing.T) {
	if _, err := NewCipher(make([]byte, 16), 1); err == nil {
		t.Fatal("16-byte key accepted")
	}
}

func TestToken(t *testing.T) {
	a, err := Token("whsec_", 32)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Token("whsec_", 32)
	if !strings.HasPrefix(a, "whsec_") || len(a) != len("whsec_")+43 || a == b {
		t.Fatalf("bad tokens %q %q", a, b)
	}
}
