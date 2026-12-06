# Security model

This page summarizes what HookFlow defends against and how. Design rationale lives in the ADRs
(`docs/decisions/0004`, `0005`, `0008`) and in [ssrf.md](architecture/ssrf.md).

## Assets

| Asset | Why it matters |
|---|---|
| Event payloads | business data of every tenant (payments, orders) |
| Endpoint signing secrets | let anyone forge webhooks a receiver would trust |
| API keys and user credentials | full access to a tenant |
| Internal network | HookFlow makes outbound HTTP requests on behalf of tenants |

## Threats and mitigations

| Threat | Mitigation | Where |
|---|---|---|
| Tenant A reads or changes tenant B's data | Every query is scoped by `organization_id` from the authenticated principal; composite foreign keys make cross-tenant links impossible in the schema; foreign resources return 404 | repositories, `migrations/000003`, `tests/integration/tenancy_test.go` |
| Stolen database dump | Passwords: bcrypt. API keys: SHA-256 of 256-bit random keys. Signing secrets: AES-256-GCM with a key that is not in the database, bound to the row by AAD | `internal/auth`, `internal/secrets` |
| Password guessing | bcrypt cost 12; per-IP login throttling; per-account lockout after repeated failures | `internal/ratelimit`, `internal/organization` |
| Account enumeration | Identical 401 for unknown email and wrong password, with equalized timing (dummy bcrypt); lockouts counted for unknown emails too | `organization.Login` |
| Leaked API key | Scoped (`events:write` by default), revocable, optional expiry; keys cannot manage members, keys or settings | `internal/auth/rbac.go` |
| Privilege escalation inside a tenant | RBAC checked per route; roles re-read on every request; only owners manage owners; the last owner cannot be removed | `internal/api/router.go` |
| SSRF (requests to internal services, cloud metadata) | https only, public addresses only, checked at registration **and** on the dialled IP at connect time (defeats DNS rebinding); no redirects; no proxies | `internal/netguard` |
| Forged or replayed webhooks | HMAC-SHA256 over timestamp and body; receivers reject signatures older than 5 minutes; constant-time comparison | `pkg/webhook` |
| Abuse of public endpoints | Per-IP limits on register and login; request body limits; strict JSON decoding (unknown fields rejected) | `internal/middleware`, `internal/httpx` |
| Spoofed client IP (to dodge limits) | `X-Forwarded-For` honored only from `TRUSTED_PROXY_CIDRS`, using the rightmost untrusted hop | `middleware.ClientIPFrom` |
| Information leakage | Internal errors become a generic 500 (details only in logs); `/ready` hides error text; secrets never logged; secret material shown once | `internal/httpx`, `internal/health` |
| Metrics scraping by outsiders | `METRICS_TOKEN` bearer token on `/metrics` (required in production) | `middleware.BearerToken` |
| Tampering with history | Audit log rows are immutable (a trigger rejects UPDATE); replays never modify originals | `migrations/000004`, `internal/replay` |
| Misconfiguration in production | Startup fails with placeholder secrets, `ALLOW_INSECURE_HTTP`, low bcrypt cost or a missing metrics token | `internal/config` |

## Known gaps (v1)

* No email verification or password reset flow, so registration reveals whether an email is taken (409).
* No multi-factor authentication.
* Row-level security is not enabled; isolation relies on scoped queries and composite foreign keys,
  backed by tests.
* Encryption key rotation is prepared (key version column) but not implemented.
* TLS is expected to be terminated in front of HookFlow; the services speak plain HTTP.
