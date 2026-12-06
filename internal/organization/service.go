// Package organization implements tenants: registration, login, organization
// settings and membership management.
package organization

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/mail"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookflow/internal/apperr"
	"hookflow/internal/audit"
	"hookflow/internal/auth"
	"hookflow/internal/database"
	"hookflow/internal/ratelimit"
)

// Organization is a tenant.
type Organization struct {
	ID                   uuid.UUID `json:"id"`
	Name                 string    `json:"name"`
	Slug                 string    `json:"slug"`
	RetryScheduleSeconds []int32   `json:"retry_schedule_seconds"`
	MaxAttempts          int       `json:"max_attempts"`
	EventRetentionDays   int32     `json:"event_retention_days"`
	CreatedAt            time.Time `json:"created_at"`
	UpdatedAt            time.Time `json:"updated_at"`
}

// User is a person who can log in.
type User struct {
	ID        uuid.UUID `json:"id"`
	Email     string    `json:"email"`
	FullName  string    `json:"full_name"`
	CreatedAt time.Time `json:"created_at"`
}

// Member is a user's membership in an organization.
type Member struct {
	UserID   uuid.UUID `json:"user_id"`
	Email    string    `json:"email"`
	FullName string    `json:"full_name"`
	Role     auth.Role `json:"role"`
	JoinedAt time.Time `json:"joined_at"`
}

// AuthResult is returned by Register and Login.
type AuthResult struct {
	AccessToken  string       `json:"access_token"`
	TokenType    string       `json:"token_type"`
	ExpiresIn    int          `json:"expires_in"`
	ExpiresAt    time.Time    `json:"expires_at"`
	User         User         `json:"user"`
	Organization Organization `json:"organization"`
	Role         auth.Role    `json:"role"`
}

// Limits on organization settings (mirrored by DB constraints).
const (
	maxRetries         = 20
	maxRetryDelaySec   = 86400
	minRetentionDays   = 1
	maxRetentionDays   = 365
	maxNameLength      = 200
	maxEmailLength     = 320
	derivedSlugRetries = 3
)

var slugRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,62}$`)

// Service implements organization use cases.
type Service struct {
	pool   *pgxpool.Pool
	hasher *auth.PasswordHasher
	tokens *auth.TokenManager

	// Optional failed-login lockout (see WithLoginLockout).
	lockout      *ratelimit.FixedWindow
	lockoutLimit int
	lockoutTTL   time.Duration
}

// WithLoginLockout refuses logins for an account after limit failed attempts
// within window. Failures are counted per email whether or not the account
// exists, so a lockout response does not reveal which emails are registered.
// This stops distributed password guessing that per-IP limits miss; the
// trade-off is that an attacker can temporarily lock a victim's account,
// which is why the window is short and successful logins reset the count.
func (s *Service) WithLoginLockout(fw *ratelimit.FixedWindow, limit int, window time.Duration) *Service {
	s.lockout, s.lockoutLimit, s.lockoutTTL = fw, limit, window
	return s
}

// NewService returns a Service.
func NewService(pool *pgxpool.Pool, hasher *auth.PasswordHasher, tokens *auth.TokenManager) *Service {
	return &Service{pool: pool, hasher: hasher, tokens: tokens}
}

// RegisterInput creates an organization and its first (owner) user.
type RegisterInput struct {
	OrganizationName string `json:"organization_name"`
	OrganizationSlug string `json:"organization_slug"`
	Email            string `json:"email"`
	Password         string `json:"password"`
	FullName         string `json:"full_name"`
}

// Register creates an organization, its owner and returns an access token.
func (s *Service) Register(ctx context.Context, in RegisterInput) (AuthResult, error) {
	var fe apperr.Fields
	name := strings.TrimSpace(in.OrganizationName)
	if name == "" || utf8.RuneCountInString(name) > maxNameLength {
		fe.Add("organization_name", "must be between 1 and 200 characters")
	}
	slug := strings.TrimSpace(in.OrganizationSlug)
	derived := slug == ""
	if derived {
		slug = slugify(name)
	} else if !slugRe.MatchString(slug) {
		fe.Add("organization_slug", "must be 2-63 lowercase letters, digits or hyphens, starting with a letter or digit")
	}
	email, ok := normalizeEmail(in.Email)
	if !ok {
		fe.Add("email", "must be a valid email address")
	}
	if issue := auth.PasswordIssue(in.Password); issue != "" {
		fe.Add("password", issue)
	}
	fullName := strings.TrimSpace(in.FullName)
	if utf8.RuneCountInString(fullName) > maxNameLength {
		fe.Add("full_name", "must be at most 200 characters")
	}
	if err := fe.Err(); err != nil {
		return AuthResult{}, err
	}

	// bcrypt is slow on purpose: never run it while holding a transaction.
	hash, err := s.hasher.Hash(in.Password)
	if err != nil {
		return AuthResult{}, err
	}

	var (
		user User
		org  Organization
	)
	for attempt := 0; ; attempt++ {
		err = database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
			var err error
			if user, err = insertUser(ctx, tx, email, hash, fullName); err != nil {
				return err
			}
			if org, err = insertOrganization(ctx, tx, name, slug); err != nil {
				return err
			}
			if err := insertMember(ctx, tx, org.ID, user.ID, auth.RoleOwner); err != nil {
				return err
			}
			p := auth.Principal{OrganizationID: org.ID, ActorType: auth.ActorUser, ActorID: user.ID, Role: auth.RoleOwner}
			return audit.Record(ctx, tx, audit.For(p, audit.ActionOrganizationRegistered, "organization", org.ID.String(),
				map[string]any{"slug": org.Slug, "owner_email": user.Email}))
		})
		if database.IsUniqueViolation(err, "organizations_slug_key") && derived && attempt < derivedSlugRetries {
			slug = withRandomSuffix(slugify(name))
			continue
		}
		break
	}
	switch {
	case database.IsUniqueViolation(err, "users_email_lower_key"):
		return AuthResult{}, apperr.Conflict("email_taken", "an account with this email already exists")
	case database.IsUniqueViolation(err, "organizations_slug_key"):
		return AuthResult{}, apperr.Conflict("slug_taken", "organization slug is already in use")
	case err != nil:
		return AuthResult{}, err
	}
	return s.issue(user, org, auth.RoleOwner)
}

// LoginInput authenticates a user. OrganizationSlug is required only when the
// user belongs to more than one organization.
type LoginInput struct {
	Email            string `json:"email"`
	Password         string `json:"password"`
	OrganizationSlug string `json:"organization_slug"`
}

var errBadLogin = apperr.Unauthenticated("invalid email or password")

// Login verifies credentials and returns an access token.
func (s *Service) Login(ctx context.Context, in LoginInput) (AuthResult, error) {
	email, _ := normalizeEmail(in.Email)
	lockKey := "login_failures:" + email
	if s.lockout != nil && email != "" {
		// Redis errors fail open: the login proceeds (bcrypt still slows guessing).
		if d, _ := s.lockout.Exceeded(ctx, lockKey, s.lockoutLimit); !d.Allowed {
			return AuthResult{}, apperr.RateLimited("too many failed login attempts for this account; retry later", d.RetryAfter)
		}
	}
	fail := func() (AuthResult, error) {
		if s.lockout != nil && email != "" {
			_, _ = s.lockout.Hit(ctx, lockKey, s.lockoutLimit, s.lockoutTTL)
		}
		return AuthResult{}, errBadLogin
	}

	user, hash, err := getUserByEmail(ctx, s.pool, email)
	if errors.Is(err, pgx.ErrNoRows) {
		s.hasher.VerifyDummy(in.Password) // equalize timing for unknown emails
		return fail()
	}
	if err != nil {
		return AuthResult{}, err
	}
	if !s.hasher.Verify(hash, in.Password) {
		return fail()
	}
	if s.lockout != nil {
		_ = s.lockout.Reset(ctx, lockKey)
	}

	memberships, err := listMemberships(ctx, s.pool, user.ID)
	if err != nil {
		return AuthResult{}, err
	}
	var chosen *membership
	slug := strings.TrimSpace(in.OrganizationSlug)
	switch {
	case slug != "":
		for i := range memberships {
			if memberships[i].org.Slug == slug {
				chosen = &memberships[i]
			}
		}
		if chosen == nil {
			return AuthResult{}, errBadLogin
		}
	case len(memberships) == 1:
		chosen = &memberships[0]
	case len(memberships) == 0:
		return AuthResult{}, apperr.Unauthenticated("user does not belong to any organization")
	default:
		return AuthResult{}, apperr.Invalid("user belongs to several organizations",
			apperr.FieldError{Field: "organization_slug", Issue: "is required for users in more than one organization"})
	}

	p := auth.Principal{OrganizationID: chosen.org.ID, ActorType: auth.ActorUser, ActorID: user.ID, Role: chosen.role}
	if err := audit.Record(ctx, s.pool, audit.For(p, audit.ActionUserLogin, "user", user.ID.String(), nil)); err != nil {
		return AuthResult{}, err
	}
	return s.issue(user, chosen.org, chosen.role)
}

func (s *Service) issue(user User, org Organization, role auth.Role) (AuthResult, error) {
	tok, exp, err := s.tokens.Issue(user.ID, org.ID)
	if err != nil {
		return AuthResult{}, err
	}
	return AuthResult{
		AccessToken:  tok,
		TokenType:    "Bearer",
		ExpiresIn:    int(time.Until(exp).Seconds()),
		ExpiresAt:    exp,
		User:         user,
		Organization: org,
		Role:         role,
	}, nil
}

// Get returns the caller's organization.
func (s *Service) Get(ctx context.Context, p auth.Principal) (Organization, error) {
	org, err := getOrganization(ctx, s.pool, p.OrganizationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Organization{}, apperr.NotFound("organization")
	}
	return org, err
}

// UpdateInput changes organization settings. Nil fields are left unchanged.
type UpdateInput struct {
	Name                 *string  `json:"name"`
	RetryScheduleSeconds *[]int32 `json:"retry_schedule_seconds"`
	EventRetentionDays   *int32   `json:"event_retention_days"`
}

// Update changes organization settings and records what changed.
func (s *Service) Update(ctx context.Context, p auth.Principal, in UpdateInput) (Organization, error) {
	var fe apperr.Fields
	if in.Name != nil {
		n := strings.TrimSpace(*in.Name)
		in.Name = &n
		if n == "" || utf8.RuneCountInString(n) > maxNameLength {
			fe.Add("name", "must be between 1 and 200 characters")
		}
	}
	if in.RetryScheduleSeconds != nil {
		sched := *in.RetryScheduleSeconds
		if len(sched) > maxRetries {
			fe.Add("retry_schedule_seconds", fmt.Sprintf("must have at most %d entries", maxRetries))
		}
		for _, d := range sched {
			if d < 1 || d > maxRetryDelaySec {
				fe.Add("retry_schedule_seconds", fmt.Sprintf("each delay must be between 1 and %d seconds", maxRetryDelaySec))
				break
			}
		}
	}
	if in.EventRetentionDays != nil && (*in.EventRetentionDays < minRetentionDays || *in.EventRetentionDays > maxRetentionDays) {
		fe.Add("event_retention_days", fmt.Sprintf("must be between %d and %d", minRetentionDays, maxRetentionDays))
	}
	if err := fe.Err(); err != nil {
		return Organization{}, err
	}

	var org Organization
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		before, err := getOrganizationForUpdate(ctx, tx, p.OrganizationID)
		if err != nil {
			return err
		}
		changes := map[string]any{}
		after := before
		if in.Name != nil && *in.Name != before.Name {
			changes["name"] = map[string]any{"from": before.Name, "to": *in.Name}
			after.Name = *in.Name
		}
		if in.RetryScheduleSeconds != nil && !equalInts(*in.RetryScheduleSeconds, before.RetryScheduleSeconds) {
			changes["retry_schedule_seconds"] = map[string]any{"from": before.RetryScheduleSeconds, "to": *in.RetryScheduleSeconds}
			after.RetryScheduleSeconds = *in.RetryScheduleSeconds
		}
		if in.EventRetentionDays != nil && *in.EventRetentionDays != before.EventRetentionDays {
			changes["event_retention_days"] = map[string]any{"from": before.EventRetentionDays, "to": *in.EventRetentionDays}
			after.EventRetentionDays = *in.EventRetentionDays
		}
		if len(changes) == 0 {
			org = before
			return nil
		}
		if org, err = updateOrganization(ctx, tx, after); err != nil {
			return err
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionOrganizationUpdated, "organization", org.ID.String(),
			map[string]any{"changes": changes}))
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Organization{}, apperr.NotFound("organization")
	}
	return org, err
}

// ListMembers returns the organization's members.
func (s *Service) ListMembers(ctx context.Context, p auth.Principal) ([]Member, error) {
	return listMembers(ctx, s.pool, p.OrganizationID)
}

// AddMemberInput creates a new user inside the caller's organization.
type AddMemberInput struct {
	Email    string    `json:"email"`
	FullName string    `json:"full_name"`
	Password string    `json:"password"`
	Role     auth.Role `json:"role"`
}

// AddMember creates a user account with the given role. Adding existing
// accounts (multi-organization invitations) is intentionally not supported
// in v1: it would let any admin attach arbitrary users to their organization.
func (s *Service) AddMember(ctx context.Context, p auth.Principal, in AddMemberInput) (Member, error) {
	var fe apperr.Fields
	email, ok := normalizeEmail(in.Email)
	if !ok {
		fe.Add("email", "must be a valid email address")
	}
	if issue := auth.PasswordIssue(in.Password); issue != "" {
		fe.Add("password", issue)
	}
	if !in.Role.Valid() {
		fe.Add("role", "must be one of owner, admin, developer, viewer")
	}
	fullName := strings.TrimSpace(in.FullName)
	if utf8.RuneCountInString(fullName) > maxNameLength {
		fe.Add("full_name", "must be at most 200 characters")
	}
	if err := fe.Err(); err != nil {
		return Member{}, err
	}
	if in.Role == auth.RoleOwner && !p.IsOwner() {
		return Member{}, apperr.Forbidden("only owners can grant the owner role")
	}

	hash, err := s.hasher.Hash(in.Password)
	if err != nil {
		return Member{}, err
	}
	var m Member
	err = database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		user, err := insertUser(ctx, tx, email, hash, fullName)
		if err != nil {
			return err
		}
		if err := insertMember(ctx, tx, p.OrganizationID, user.ID, in.Role); err != nil {
			return err
		}
		m = Member{UserID: user.ID, Email: user.Email, FullName: user.FullName, Role: in.Role, JoinedAt: user.CreatedAt}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionMemberAdded, "user", user.ID.String(),
			map[string]any{"email": user.Email, "role": in.Role}))
	})
	if database.IsUniqueViolation(err, "users_email_lower_key") {
		return Member{}, apperr.Conflict("email_taken", "an account with this email already exists")
	}
	return m, err
}

// UpdateMemberRole changes a member's role.
func (s *Service) UpdateMemberRole(ctx context.Context, p auth.Principal, userID uuid.UUID, role auth.Role) (Member, error) {
	if !role.Valid() {
		return Member{}, apperr.Invalid("request validation failed",
			apperr.FieldError{Field: "role", Issue: "must be one of owner, admin, developer, viewer"})
	}
	var m Member
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		current, err := s.checkOwnerRules(ctx, tx, p, userID, role)
		if err != nil {
			return err
		}
		if current.Role == role {
			m = current
			return nil
		}
		if err := updateMemberRole(ctx, tx, p.OrganizationID, userID, role); err != nil {
			return err
		}
		m = current
		m.Role = role
		return audit.Record(ctx, tx, audit.For(p, audit.ActionMemberRoleChanged, "user", userID.String(),
			map[string]any{"from": current.Role, "to": role}))
	})
	return m, err
}

// RemoveMember removes a user from the organization.
func (s *Service) RemoveMember(ctx context.Context, p auth.Principal, userID uuid.UUID) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		current, err := s.checkOwnerRules(ctx, tx, p, userID, "")
		if err != nil {
			return err
		}
		if err := deleteMember(ctx, tx, p.OrganizationID, userID); err != nil {
			return err
		}
		return audit.Record(ctx, tx, audit.For(p, audit.ActionMemberRemoved, "user", userID.String(),
			map[string]any{"email": current.Email, "role": current.Role}))
	})
}

// checkOwnerRules enforces: only owners may modify owners or grant ownership,
// and the last owner can be neither demoted nor removed. newRole is "" for
// removal. Owner rows are locked so concurrent demotions are serialized.
func (s *Service) checkOwnerRules(ctx context.Context, tx pgx.Tx, p auth.Principal, userID uuid.UUID, newRole auth.Role) (Member, error) {
	owners, err := lockOwners(ctx, tx, p.OrganizationID)
	if err != nil {
		return Member{}, err
	}
	current, err := getMember(ctx, tx, p.OrganizationID, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Member{}, apperr.NotFound("member")
	}
	if err != nil {
		return Member{}, err
	}
	touchesOwner := current.Role == auth.RoleOwner || newRole == auth.RoleOwner
	if touchesOwner && !p.IsOwner() {
		return Member{}, apperr.Forbidden("only owners can modify owners or grant the owner role")
	}
	losingOwner := current.Role == auth.RoleOwner && newRole != auth.RoleOwner
	if losingOwner && owners <= 1 {
		return Member{}, apperr.Conflict("last_owner", "an organization must keep at least one owner")
	}
	return current, nil
}

// --- helpers -----------------------------------------------------------------

func normalizeEmail(s string) (string, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" || len(s) > maxEmailLength {
		return "", false
	}
	a, err := mail.ParseAddress(s)
	if err != nil || a.Address != s {
		return "", false
	}
	return s, true
}

func slugify(name string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(name) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			dash = false
		case !dash && b.Len() > 0:
			b.WriteByte('-')
			dash = true
		}
	}
	s := strings.Trim(b.String(), "-")
	if len(s) > 50 {
		s = strings.Trim(s[:50], "-")
	}
	if !slugRe.MatchString(s) {
		return withRandomSuffix("org")
	}
	return s
}

func withRandomSuffix(base string) string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	if len(base) > 55 {
		base = base[:55]
	}
	return strings.Trim(base, "-") + "-" + hex.EncodeToString(b)
}

func equalInts(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
