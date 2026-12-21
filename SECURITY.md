# Security

`drlock` is an advisory coordination library, not an authorization system. A
lock only serializes processes that cooperate through the same store.

## Threat model

- **A lock is not access control.** Holding a lock does not grant permission to
  a resource, and an expired holder is not physically stopped. Protect the
  resource itself with authentication, authorization, version/CAS checks, or
  equivalent stale-write rejection.
- **`contextId` is not a secret or auth token.** Passing it to a trusted peer
  lets that peer join the context; it grants nothing else.
- **`workerId` is not an authentication token.** It identifies one manager's
  hold set and is not secret.
- **Store access is the trust boundary.** Redis, PostgreSQL, and the file
  directory must be reachable only by trusted workloads. Use TLS where
  available, least-privilege credentials, network isolation, and backups as
  appropriate.
- **FileStore needs directory protection.** Anyone who can read or modify the
  lock directory can observe or break coordination. FileStore creates a missing
  directory with mode `0700` and new lock/mutex files with mode `0600`, but an
  existing directory and the process umask remain the operator's responsibility.
  Use restrictive filesystem permissions and do not place the directory on an
  untrusted shared mount.
- **Expensive introspection can be abused.** `list()`/`getLockInfoAll()` and
  large key sets can consume store resources; do not expose them as
  unauthenticated public APIs.

## Known non-issues

These are design boundaries, not vulnerabilities:

- an expired holder may still write until the resource rejects it;
- Redis failover can briefly lose locks and allow overlap;
- FileStore is not guaranteed on NFS or object-store mounts;
- FileStore's sidecar `.mutex` is best-effort, not an OS file lock. Its stale-age
  cleanup is independent of lock TTL; heartbeat and `dev/ino` ownership checks
  narrow, but cannot eliminate, the window where a process paused inside a
  mutation is overtaken by a contender's stale-mutex cleanup. Use Redis/PostgreSQL
  or a custom OS-lock store when strict file coordination matters;
- a context id collision joins two executions into one context.

See [Architecture](docs/architecture.md) and
[Operations](docs/operations.md) for the failure model.

## Supported versions

Before 1.0, security fixes target the latest `main` only. Pin a commit or
release and follow [CHANGELOG.md](CHANGELOG.md) when upgrading.

## Reporting a vulnerability

Do not open a public issue for a suspected vulnerability. Use GitHub's private
vulnerability reporting for this repository: **Security → Report a
vulnerability**.

Please include the affected version/commit, reproduction steps, impact,
relevant logs, and any proof of concept. Avoid including real credentials,
customer data, or other sensitive information.
