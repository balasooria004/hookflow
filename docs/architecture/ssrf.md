# How webhook destination URLs are validated (SSRF protection)

HookFlow sends HTTP requests to URLs chosen by its users. Without controls, a user could register
`http://169.254.169.254/latest/meta-data/` (cloud credentials), `http://localhost:5432` or an
internal admin service and use HookFlow as a proxy into private infrastructure. This is
server-side request forgery (SSRF).

Code: `internal/netguard`.

## At registration and on URL change (Phase 2, implemented)

`netguard.Policy.ValidateURL` rejects the URL unless **all** of these hold:

1. It parses as an absolute URL of at most 2048 characters.
2. The scheme is `https` (`http` only if `ALLOW_INSECURE_HTTP=true`, which production refuses).
3. It contains no credentials (`user:pass@`) and no fragment.
4. The host is not an ambiguous numeric form (`2130706433`, `0x7f.1`) that some resolvers would
   treat as an IP address.
5. If the host is an IP literal, that address is allowed (see below).
6. Otherwise the host resolves (3 s timeout) and **every** resolved address is allowed. A name that
   resolves to one public and one private address is rejected, because the dialer could pick either.

An address is allowed unless it falls into a blocked range, after unmapping IPv4-mapped IPv6
(`::ffff:127.0.0.1` → `127.0.0.1`):

| Blocked | Why |
|---|---|
| `127.0.0.0/8`, `::1` | loopback |
| `10/8`, `172.16/12`, `192.168/16`, `fc00::/7` | private networks |
| `169.254/16`, `fe80::/10` | link-local, including cloud metadata `169.254.169.254` |
| `100.64/10` | carrier-grade NAT |
| `0/8`, `::`, `224/4`, `240/4`, `ff00::/8` | unspecified, multicast, reserved, broadcast |
| `64:ff9b::/96`, `2002::/16`, `2001::/32` | NAT64 / 6to4 / Teredo, which can embed private IPv4 addresses |
| documentation and benchmarking ranges | never legitimate destinations |

`SSRF_ALLOWED_CIDRS` can allow specific private ranges. It exists only so the local Docker demo can
reach mock receivers on the Docker bridge network, and should be empty in production.

## At delivery time (Phase 3, planned)

Validation at registration is not enough: DNS can change afterwards (**DNS rebinding** — a name
resolves to a public IP when registered and to `127.0.0.1` later). The delivery HTTP client
therefore:

- checks the **actual IP being dialled** in `net.Dialer.Control`, using the same `IsAllowed` policy,
  so the check covers every connection, including after DNS changes;
- does not follow redirects (a redirect to `http://169.254.169.254` would bypass the check);
- ignores `HTTP_PROXY` environment variables;
- applies strict connect, TLS and total timeouts.
