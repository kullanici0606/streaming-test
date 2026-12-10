# SFTPGo S3 browser

Web file browser for S3 buckets. Each bucket has its own access/secret key,
and users log in with LDAP. Access is controlled by LDAP group membership.

## How it fits together

```
LDAP group  s3_marketing ──► SFTPGo group  s3_marketing ──► virtual folder /marketing
                                                             (bucket "marketing", keys A)
LDAP group  s3_finance   ──► SFTPGo group  s3_finance   ──► virtual folder /finance
                                                             (bucket "finance", keys B)
```

A user in both LDAP groups sees `/marketing` and `/finance` in the web client.

## Start

```sh
cp .env.example .env      # edit values
mkdir -p certs            # copy cert.pem + key.pem here
docker compose up -d
docker compose logs -f    # check the auth plugin started without errors
```

Admin UI: `https://<DOMAIN>/web/admin`; users go to `https://<DOMAIN>/web/client`.
Log in with the admin credentials from `.env`. Admins are local to SFTPGo and
don't use LDAP.

### TLS (Caddy)

Caddy terminates HTTPS with your own certificate. Put the files in `./certs/`:

- `certs/cert.pem`: server certificate followed by any intermediate CA certs
  (full chain). Its SAN must include `DOMAIN`.
- `certs/key.pem`: unencrypted private key (`chmod 600`).

No Let's Encrypt is used. Port 80 only redirects to HTTPS. SFTPGo's port 8080
isn't published on the host. After renewing the cert, run
`docker compose exec caddy caddy reload --config /etc/caddy/Caddyfile`
(or `docker compose restart caddy`).

## Add a bucket (once per bucket)

1. **Folders → Add**
   - Name: `marketing`
   - Storage: **AWS S3 (Compatible)**
   - Bucket, Region, Access Key, Access Secret for *this* bucket
   - Endpoint: leave empty for AWS. For MinIO/Ceph/Garage etc., set the URL
     and usually tick **Use path-style addressing**.
   - Key prefix (optional): limits the folder to `some/path/` inside the bucket
2. **Groups → Add**
   - Name: `s3_marketing`. It must match the LDAP group CN exactly, in
     lowercase and with the prefix included.
   - *Virtual folders* tab: add folder `marketing`, virtual path `/marketing`
   - *ACLs*: set permissions, e.g. `*` (full) or `list, download` (read-only)
3. In LDAP, add users to the group `cn=s3_marketing,...`.

Create the SFTPGo group **before** anyone logs in with that LDAP group.

## Notes

- Users are created automatically on their first LDAP login. They appear under
  **Users** and can be adjusted there.
- With `REQUIRE_GROUPS=true`, LDAP users who are in no `s3_*` group can't log in.
- The users' own home directory lives on the local `sftpgo-data` volume. To
  stop them uploading there, set the root (`/`) permission to `list` in each
  group's ACLs.
- S3 secrets are stored encrypted in the SQLite DB in the `sftpgo-home`
  volume. Back up that volume.
- Upgrade: `docker compose pull && docker compose up -d`.
- Docs: https://docs.sftpgo.com, plugin: https://github.com/sftpgo/sftpgo-plugin-auth
