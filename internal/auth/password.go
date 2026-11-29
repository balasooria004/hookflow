package auth

import (
	"fmt"
	"unicode/utf8"

	"golang.org/x/crypto/bcrypt"
)

const (
	// MinPasswordLength is the minimum number of characters in a password.
	MinPasswordLength = 10
	// MaxPasswordBytes is bcrypt's input limit; longer inputs would be silently truncated.
	MaxPasswordBytes = 72
)

// PasswordIssue returns a description of why p is unacceptable, or "".
func PasswordIssue(p string) string {
	switch {
	case utf8.RuneCountInString(p) < MinPasswordLength:
		return fmt.Sprintf("must be at least %d characters", MinPasswordLength)
	case len(p) > MaxPasswordBytes:
		return fmt.Sprintf("must be at most %d bytes", MaxPasswordBytes)
	}
	return ""
}

// PasswordHasher hashes and verifies passwords with bcrypt.
type PasswordHasher struct {
	cost      int
	dummyHash []byte
}

// NewPasswordHasher returns a hasher using the given bcrypt cost.
func NewPasswordHasher(cost int) (*PasswordHasher, error) {
	if cost < bcrypt.MinCost || cost > bcrypt.MaxCost {
		return nil, fmt.Errorf("bcrypt cost %d out of range", cost)
	}
	dummy, err := bcrypt.GenerateFromPassword([]byte("hookflow-timing-equalizer"), cost)
	if err != nil {
		return nil, fmt.Errorf("generate dummy hash: %w", err)
	}
	return &PasswordHasher{cost: cost, dummyHash: dummy}, nil
}

// Hash returns the bcrypt hash of p. Call it outside database transactions:
// it is deliberately slow.
func (h *PasswordHasher) Hash(p string) (string, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(p), h.cost)
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return string(b), nil
}

// Verify reports whether p matches hash.
func (h *PasswordHasher) Verify(hash, p string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(p)) == nil
}

// VerifyDummy performs the same work as Verify against a fixed hash. Login
// calls it for unknown emails so response time does not reveal whether an
// account exists.
func (h *PasswordHasher) VerifyDummy(p string) {
	_ = bcrypt.CompareHashAndPassword(h.dummyHash, []byte(p))
}
