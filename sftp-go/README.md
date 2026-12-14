# SFTPGo S3 browser

Web file browser for S3 buckets for the team. Each bucket has its own
access/secret key. Users log in with their LDAP username and password, and
everyone gets the same access.

```
browser ──https:8443──► Caddy ──► SFTPGo ──► S3 buckets (one folder per bucket, own keys)
                                     │
                                     └──► ldap-auth hook ──► LDAP (binds as the user)
```

| Path | What |
|---|---|
| `docker-compose.yml` | Caddy, SFTPGo, ldap-auth |
| `Caddyfile` | HTTPS on 8443 with your own certificate |
| `ldap-auth/` | Login hook (Python, ~200 lines) + tests |
| `docs/ldap-login.md` | **How the LDAP login works and how to enable it** |
| `.env.example` | All settings |

## Start

```sh
cp .env.example .env          # edit values, see docs/ldap-login.md
mkdir -p certs ldap-ca        # certs/cert.pem + key.pem, ldap-ca/ca.pem
docker compose up -d --build
docker compose logs -f
```

Admin UI: `https://<DOMAIN>:8443/web/admin` (local admin from `.env`, not LDAP).
Users: `https://<DOMAIN>:8443/web/client`.

Then create the bucket folders and the `team` group, as in
[docs/ldap-login.md, step 4](docs/ldap-login.md#4-create-the-team-group-in-sftpgo).

## TLS (Caddy)

Caddy terminates HTTPS with your own certificate in `./certs/`:

- `certs/cert.pem`: server certificate followed by any intermediate CA certs
  (full chain). Its SAN must include `DOMAIN`.
- `certs/key.pem`: unencrypted private key (`chmod 600`).

Caddy listens on 8443 (set in the `Caddyfile` site address and the compose
`ports`). Nothing listens on 80/443, and SFTPGo's 8080 isn't published.
After renewing the cert: `docker compose restart caddy`.

## Notes

- Users are created automatically on their first login and appear under
  **Users** in the admin UI.
- S3 secrets are stored encrypted in the SQLite DB in the `sftpgo-home`
  volume. Back up that volume.
- Upgrade: `docker compose pull && docker compose up -d --build`.
- Docs: https://docs.sftpgo.com (external auth: https://docs.sftpgo.com/2.6/external-auth/)
