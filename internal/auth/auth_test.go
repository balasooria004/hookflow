package auth

import (
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

var testSecret = []byte("0123456789abcdef0123456789abcdef")

func TestPasswordHashing(t *testing.T) {
	h, err := NewPasswordHasher(bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := h.Hash("correct horse battery")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(hash, "correct horse") {
		t.Fatal("hash contains plaintext")
	}
	if !h.Verify(hash, "correct horse battery") {
		t.Fatal("valid password rejected")
	}
	if h.Verify(hash, "wrong password!!") {
		t.Fatal("invalid password accepted")
	}
	h.VerifyDummy("anything") // must not panic
}

func TestPasswordIssue(t *testing.T) {
	if PasswordIssue("short") == "" {
		t.Error("short password accepted")
	}
	if PasswordIssue(strings.Repeat("a", 73)) == "" {
		t.Error("password over 72 bytes accepted")
	}
	if PasswordIssue("long enough pw") != "" {
		t.Error("valid password rejected")
	}
}

func TestTokenRoundTrip(t *testing.T) {
	m, err := NewTokenManager(testSecret, "hookflow", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	uid, oid := uuid.New(), uuid.New()
	tok, exp, err := m.Issue(uid, oid)
	if err != nil {
		t.Fatal(err)
	}
	c, err := m.Parse(tok)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if c.UserID != uid || c.OrganizationID != oid || !c.ExpiresAt.Equal(exp.Truncate(time.Second)) {
		t.Fatalf("claims = %+v", c)
	}
}

func TestTokenRejections(t *testing.T) {
	m, _ := NewTokenManager(testSecret, "hookflow", time.Hour)
	tok, _, _ := m.Issue(uuid.New(), uuid.New())

	t.Run("tampered", func(t *testing.T) {
		parts := strings.Split(tok, ".")
		parts[1] = parts[1][:len(parts[1])-2] + "AA"
		if _, err := m.Parse(strings.Join(parts, ".")); err == nil {
			t.Fatal("tampered token accepted")
		}
	})
	t.Run("wrong secret", func(t *testing.T) {
		other, _ := NewTokenManager([]byte("ffffffffffffffffffffffffffffffff"), "hookflow", time.Hour)
		if _, err := other.Parse(tok); err == nil {
			t.Fatal("token verified with wrong secret")
		}
	})
	t.Run("wrong issuer", func(t *testing.T) {
		other, _ := NewTokenManager(testSecret, "someone-else", time.Hour)
		if _, err := other.Parse(tok); err == nil {
			t.Fatal("token from another issuer accepted")
		}
	})
	t.Run("expired", func(t *testing.T) {
		later, _ := NewTokenManager(testSecret, "hookflow", time.Hour)
		later.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
		if _, err := later.Parse(tok); err == nil {
			t.Fatal("expired token accepted")
		}
	})
	t.Run("alg none", func(t *testing.T) {
		claims := jwt.MapClaims{"sub": uuid.NewString(), "org": uuid.NewString(), "iss": "hookflow",
			"aud": tokenAudience, "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix()}
		none, err := jwt.NewWithClaims(jwt.SigningMethodNone, claims).SignedString(jwt.UnsafeAllowNoneSignatureType)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.Parse(none); err == nil {
			t.Fatal("alg=none token accepted")
		}
	})
	t.Run("garbage", func(t *testing.T) {
		if _, err := m.Parse("not.a.token"); err == nil {
			t.Fatal("garbage accepted")
		}
	})
	if _, err := NewTokenManager([]byte("short"), "hookflow", time.Hour); err == nil {
		t.Fatal("short secret accepted")
	}
}

func TestAPIKeys(t *testing.T) {
	k, err := GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	if !LooksLikeAPIKey(k) {
		t.Fatalf("generated key %q not recognized", k)
	}
	k2, _ := GenerateAPIKey()
	if k == k2 {
		t.Fatal("duplicate keys")
	}
	if len(HashAPIKey(k)) != 32 || string(HashAPIKey(k)) == string(HashAPIKey(k2)) {
		t.Fatal("bad hashes")
	}
	if p := APIKeyDisplayPrefix(k); len(p) != 11 || !strings.HasPrefix(k, p) {
		t.Fatalf("prefix %q", p)
	}
	for _, s := range []string{"", "hf_short", "eyJhbGciOiJIUzI1NiJ9.x.y", "xx" + k[2:]} {
		if LooksLikeAPIKey(s) {
			t.Errorf("LooksLikeAPIKey(%q) = true", s)
		}
	}
}

func TestRBACMatrix(t *testing.T) {
	cases := []struct {
		role Role
		perm Permission
		want bool
	}{
		{RoleOwner, PermMembersWrite, true},
		{RoleAdmin, PermAPIKeysWrite, true},
		{RoleDeveloper, PermEndpointsWrite, true},
		{RoleDeveloper, PermAPIKeysWrite, false},
		{RoleDeveloper, PermMembersWrite, false},
		{RoleDeveloper, PermOrgWrite, false},
		{RoleViewer, PermEndpointsRead, true},
		{RoleViewer, PermEndpointsWrite, false},
		{RoleViewer, PermEventsWrite, false},
		{RoleViewer, PermAuditRead, false},
		{Role("superuser"), PermOrgRead, false},
	}
	for _, tc := range cases {
		if got := RoleHas(tc.role, tc.perm); got != tc.want {
			t.Errorf("RoleHas(%s, %s) = %v", tc.role, tc.perm, got)
		}
	}
}

func TestPrincipalCan(t *testing.T) {
	key := Principal{ActorType: ActorAPIKey, Scopes: map[Permission]bool{PermEventsWrite: true}}
	if !key.Can(PermEventsWrite) || key.Can(PermEventsRead) || key.Can(PermAPIKeysWrite) {
		t.Fatal("api key scopes not enforced")
	}
	user := Principal{ActorType: ActorUser, Role: RoleViewer}
	if user.Can(PermEventsWrite) || !user.Can(PermEventsRead) {
		t.Fatal("user role not enforced")
	}
	if (Principal{}).Can(PermOrgRead) {
		t.Fatal("zero principal must have no permissions")
	}
	for _, p := range []Permission{PermMembersWrite, PermAPIKeysWrite, PermOrgWrite, PermAuditRead} {
		if IsGrantableScope(p) {
			t.Errorf("%s must not be grantable to API keys", p)
		}
	}
}
