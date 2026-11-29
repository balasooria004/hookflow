package organization

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"hookflow/internal/auth"
	"hookflow/internal/database"
)

const orgColumns = `id, name, slug, retry_schedule_seconds, event_retention_days, created_at, updated_at`

func scanOrg(row pgx.Row) (Organization, error) {
	var o Organization
	err := row.Scan(&o.ID, &o.Name, &o.Slug, &o.RetryScheduleSeconds, &o.EventRetentionDays, &o.CreatedAt, &o.UpdatedAt)
	o.MaxAttempts = 1 + len(o.RetryScheduleSeconds)
	return o, err
}

func insertOrganization(ctx context.Context, q database.Querier, name, slug string) (Organization, error) {
	return scanOrg(q.QueryRow(ctx,
		`INSERT INTO organizations (name, slug) VALUES ($1, $2) RETURNING `+orgColumns, name, slug))
}

func getOrganization(ctx context.Context, q database.Querier, id uuid.UUID) (Organization, error) {
	return scanOrg(q.QueryRow(ctx, `SELECT `+orgColumns+` FROM organizations WHERE id = $1`, id))
}

func getOrganizationForUpdate(ctx context.Context, q database.Querier, id uuid.UUID) (Organization, error) {
	return scanOrg(q.QueryRow(ctx, `SELECT `+orgColumns+` FROM organizations WHERE id = $1 FOR UPDATE`, id))
}

func updateOrganization(ctx context.Context, q database.Querier, o Organization) (Organization, error) {
	return scanOrg(q.QueryRow(ctx,
		`UPDATE organizations SET name = $2, retry_schedule_seconds = $3, event_retention_days = $4
		  WHERE id = $1 RETURNING `+orgColumns,
		o.ID, o.Name, o.RetryScheduleSeconds, o.EventRetentionDays))
}

func insertUser(ctx context.Context, q database.Querier, email, hash, fullName string) (User, error) {
	var u User
	err := q.QueryRow(ctx,
		`INSERT INTO users (email, password_hash, full_name) VALUES ($1, $2, $3)
		 RETURNING id, email, full_name, created_at`, email, hash, fullName).
		Scan(&u.ID, &u.Email, &u.FullName, &u.CreatedAt)
	return u, err
}

func getUserByEmail(ctx context.Context, q database.Querier, email string) (User, string, error) {
	var (
		u    User
		hash string
	)
	err := q.QueryRow(ctx,
		`SELECT id, email, full_name, created_at, password_hash FROM users WHERE lower(email) = lower($1)`, email).
		Scan(&u.ID, &u.Email, &u.FullName, &u.CreatedAt, &hash)
	return u, hash, err
}

func insertMember(ctx context.Context, q database.Querier, orgID, userID uuid.UUID, role auth.Role) error {
	_, err := q.Exec(ctx,
		`INSERT INTO organization_members (organization_id, user_id, role) VALUES ($1, $2, $3)`,
		orgID, userID, string(role))
	if err != nil {
		return fmt.Errorf("insert member: %w", err)
	}
	return nil
}

type membership struct {
	org  Organization
	role auth.Role
}

func listMemberships(ctx context.Context, q database.Querier, userID uuid.UUID) ([]membership, error) {
	rows, err := q.Query(ctx, `
		SELECT o.id, o.name, o.slug, o.retry_schedule_seconds, o.event_retention_days, o.created_at, o.updated_at, m.role
		  FROM organization_members m JOIN organizations o ON o.id = m.organization_id
		 WHERE m.user_id = $1 ORDER BY m.created_at`, userID)
	if err != nil {
		return nil, fmt.Errorf("list memberships: %w", err)
	}
	defer rows.Close()
	var out []membership
	for rows.Next() {
		var (
			m    membership
			role string
		)
		o := &m.org
		if err := rows.Scan(&o.ID, &o.Name, &o.Slug, &o.RetryScheduleSeconds, &o.EventRetentionDays,
			&o.CreatedAt, &o.UpdatedAt, &role); err != nil {
			return nil, fmt.Errorf("scan membership: %w", err)
		}
		o.MaxAttempts = 1 + len(o.RetryScheduleSeconds)
		m.role = auth.Role(role)
		out = append(out, m)
	}
	return out, rows.Err()
}

const memberSelect = `
	SELECT u.id, u.email, u.full_name, m.role, m.created_at
	  FROM organization_members m JOIN users u ON u.id = m.user_id
	 WHERE m.organization_id = $1`

func scanMember(row pgx.Row) (Member, error) {
	var (
		m    Member
		role string
	)
	err := row.Scan(&m.UserID, &m.Email, &m.FullName, &role, &m.JoinedAt)
	m.Role = auth.Role(role)
	return m, err
}

func listMembers(ctx context.Context, q database.Querier, orgID uuid.UUID) ([]Member, error) {
	rows, err := q.Query(ctx, memberSelect+` ORDER BY m.created_at`, orgID)
	if err != nil {
		return nil, fmt.Errorf("list members: %w", err)
	}
	defer rows.Close()
	out := []Member{}
	for rows.Next() {
		m, err := scanMember(rows)
		if err != nil {
			return nil, fmt.Errorf("scan member: %w", err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func getMember(ctx context.Context, q database.Querier, orgID, userID uuid.UUID) (Member, error) {
	return scanMember(q.QueryRow(ctx, memberSelect+` AND m.user_id = $2`, orgID, userID))
}

// lockOwners locks the organization's owner rows (in a stable order, so
// concurrent callers cannot deadlock) and returns how many there are.
func lockOwners(ctx context.Context, q database.Querier, orgID uuid.UUID) (int, error) {
	rows, err := q.Query(ctx, `
		SELECT user_id FROM organization_members
		 WHERE organization_id = $1 AND role = 'owner'
		 ORDER BY user_id FOR UPDATE`, orgID)
	if err != nil {
		return 0, fmt.Errorf("lock owners: %w", err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
	}
	return n, rows.Err()
}

func updateMemberRole(ctx context.Context, q database.Querier, orgID, userID uuid.UUID, role auth.Role) error {
	_, err := q.Exec(ctx,
		`UPDATE organization_members SET role = $3 WHERE organization_id = $1 AND user_id = $2`,
		orgID, userID, string(role))
	if err != nil {
		return fmt.Errorf("update member role: %w", err)
	}
	return nil
}

func deleteMember(ctx context.Context, q database.Querier, orgID, userID uuid.UUID) error {
	_, err := q.Exec(ctx,
		`DELETE FROM organization_members WHERE organization_id = $1 AND user_id = $2`, orgID, userID)
	if err != nil {
		return fmt.Errorf("delete member: %w", err)
	}
	return nil
}
