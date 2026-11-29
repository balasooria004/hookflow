# ADR 0005: Authentication and authorization model

Status: accepted (Phase 2)

## Decisions

1. **Two credential types, one header.** Dashboard users use short-lived HS256 access tokens
   (default 1 h) from `/auth/login`; machine clients use API keys (`hf_` + 256-bit random). Both are
   sent as `Authorization: Bearer …`; the `hf_` prefix and fixed length tell them apart.

2. **Tokens carry identity, not permissions.** A token contains the user and organization only.
   The role is read from `organization_members` on every request (one primary-key lookup). Role
   changes and member removal take effect immediately, without a token denylist. No refresh tokens in v1.

3. **API keys are scoped and can never escalate.** Grantable scopes are `events:*`, `endpoints:*`
   and `deliveries:*`. Managing members, API keys, organization settings and reading the audit log
   require a user. The creator must hold every scope they grant.

4. **RBAC matrix** (`internal/auth/rbac.go`, reviewed in one place in `internal/api/router.go`):
   owner ⊇ admin ⊇ developer ⊇ viewer. Only owners can grant the owner role or change owners, and
   the last owner cannot be demoted or removed. Owner rows are locked (`FOR UPDATE`) to serialize
   concurrent demotions.

5. **No account enumeration at login.** Unknown email and wrong password return the same 401, and
   unknown emails still run a bcrypt comparison so timing is similar. Registration does reveal that an
   email is taken (409); hiding this would need an email-verification flow, which is out of scope for v1.

6. **No cross-organization invitations in v1.** `POST /organizations/me/members` creates a new user;
   adding an existing account would let any admin attach arbitrary users to their organization.
   A proper invitation flow (with acceptance by the invitee) is future work.

7. **Idempotency compares canonical payloads.** The payload hash is computed over the event type,
   source and canonical JSON (sorted keys, no whitespace, numbers kept verbatim). Re-sending the same
   event with different key order is a replay, not a conflict.

## Not yet done (tracked for Phase 5)
- Rate limiting of `/auth/login` and `/auth/register` (brute force, abuse).
- Trusted-proxy support for client IPs (`X-Forwarded-For` is ignored today).
- Encryption key rotation (the `signing_secret_key_version` column is in place).
