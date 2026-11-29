# ADR 0004: How secrets are stored

Status: accepted

| Secret | Storage | Why |
|---|---|---|
| User passwords | bcrypt (cost 12) | Low-entropy, human-chosen: needs a slow, salted hash. |
| API keys | SHA-256 of a 256-bit random key; lookup by hash; display prefix only | High-entropy keys cannot be brute-forced, so a fast hash is safe and keeps per-request auth cheap. Plaintext shown once. |
| Endpoint signing secrets | AES-256-GCM with `ENCRYPTION_KEY` from the environment; `signing_secret_key_version` column | HMAC signing needs the plaintext, so hashing is impossible. Encryption keeps a database dump useless without the key; the version column allows key rotation. |
| JWT signing key | `JWT_SECRET` env var, never in the database | Standard. |

Secrets are never logged, never returned after creation (except an explicit rotate response), and never
stored in `delivery_attempts.request_headers`.
