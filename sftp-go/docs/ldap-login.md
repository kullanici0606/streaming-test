# LDAP login for SFTPGo (no service account)

SFTPGo's official LDAP plugin needs a service account to search the
directory. Our LDAP server refuses anonymous searches and we don't use
service accounts, so login goes through a small hook (`ldap-auth/`) instead.
It binds to LDAP **as the user**, with the username and password they typed,
like our other services do.

## How it works

```
browser ──https──► Caddy :8443 ──► SFTPGo ──POST /auth──► ldap-auth ──bind as user──► LDAP
                                     ▲                        │
                                     └──── 200 + user JSON ───┘   (or 401 = wrong login)
```

1. A user logs in on the SFTPGo web client.
2. SFTPGo sends the username and password to `http://ldap-auth:9000/auth`
   (SFTPGo's *external auth hook*), with a shared secret header.
3. The hook builds the bind name from `LDAP_BIND_TEMPLATE`, e.g.
   `jdoe@corp.example` or `uid=jdoe,ou=people,dc=example,dc=com`, and binds.
4. Optional: if `LDAP_USER_FILTER` is set, it then searches (still as the
   user) and requires exactly one match. This is how you limit access to a
   group.
5. On success it returns an SFTPGo user:
   - **first login:** a new user `jdoe` in the primary group `team`, with
     `list` permission on its local home `/` (setting `SFTPGO_ROOT_PERMISSIONS`);
   - **later logins:** the existing user unchanged, so edits made in the admin
     UI (disabling a user, extra permissions…) are kept.

The hook never stores passwords. Empty passwords are rejected before they
reach LDAP: an empty password would otherwise become an "unauthenticated
bind", which some servers accept as anonymous. Usernames are lowercased and
limited to `a-z 0-9 . _ -` (max 64 characters).

SFTPGo admins (`/web/admin`) are local accounts and don't go through the hook.

## Enabling it

### 1. Find your bind format

Test which bind name your LDAP server accepts, from the Docker host:

```sh
# Active Directory
LDAPTLS_CACERT=ldap-ca/ca.pem ldapsearch -x -H ldaps://ldap.example.com:636 \
  -D "yourname@corp.example" -W -b "dc=corp,dc=example" "(sAMAccountName=yourname)" dn

# OpenLDAP / FreeIPA
LDAPTLS_CACERT=ldap-ca/ca.pem ldapsearch -x -H ldaps://ldap.example.com:636 \
  -D "uid=yourname,ou=people,dc=example,dc=com" -W -b "dc=example,dc=com" "(uid=yourname)" dn
```

The `-D` value that works, with your name replaced by `{username}`, is your
`LDAP_BIND_TEMPLATE`.

### 2. LDAP CA certificate

Put the CA that signed the LDAP server's certificate in `ldap-ca/ca.pem`.
The hook always verifies the certificate and the hostname, so `LDAP_URL` must
use a name that's in the certificate. Check it with:

```sh
openssl s_client -connect ldap.example.com:636 -CAfile ldap-ca/ca.pem </dev/null 2>/dev/null \
  | grep "Verify return code"     # expect 0 (ok)
```

If the LDAP certificate comes from a public CA, set `LDAP_CA_FILE=` (empty)
instead.

### 3. Configure `.env`

| Variable | Required | Meaning |
|---|---|---|
| `HOOK_SECRET` | yes | Shared secret between SFTPGo and the hook. `openssl rand -hex 32` |
| `LDAP_URL` | yes | `ldaps://host:636`, or `ldap://host:389` with `LDAP_STARTTLS=1` |
| `LDAP_BIND_TEMPLATE` | yes | Bind name with `{username}` placeholder (step 1) |
| `LDAP_STARTTLS` | no | `1` to use StartTLS on `ldap://`. Default `0` |
| `LDAP_CA_FILE` | no | CA bundle path in the container. Default: public CAs |
| `LDAP_BASE_DN` + `LDAP_USER_FILTER` | no | Restrict who can log in (see below) |
| `SFTPGO_TEAM_GROUP` | no | SFTPGo group given to every user. Default `team` |
| `SFTPGO_ROOT_PERMISSIONS` | no | Permissions on the user's own `/`. Default `list` |

Plain `ldap://` without StartTLS sends passwords in clear text, so don't use it.

**Restricting to a group.** Without a filter, anyone with a valid LDAP
password can log in. To allow only one group:

```sh
LDAP_BASE_DN=DC=corp,DC=example
# AD, including nested groups:
LDAP_USER_FILTER=(&(sAMAccountName={username})(memberOf:1.2.840.113556.1.4.1941:=CN=S3 Team,OU=Groups,DC=corp,DC=example))
# OpenLDAP (memberOf overlay):
LDAP_USER_FILTER=(&(uid={username})(memberOf=cn=s3-team,ou=groups,dc=example,dc=com))
```

Users must be allowed to read their own entry (true by default in AD and most
OpenLDAP setups). Test the filter with `ldapsearch -D <your bind name> -W`
first.

### 4. Create the `team` group in SFTPGo

Start the stack and log in to `https://<DOMAIN>:8443/web/admin`:

```sh
docker compose up -d --build
```

1. **Folders → Add**, once per bucket: storage *AWS S3 (Compatible)*, bucket,
   region, access key and secret for that bucket (endpoint + path-style for
   MinIO/Ceph/etc.).
2. **Groups → Add**, name `team` (same as `SFTPGO_TEAM_GROUP`):
   - *Virtual folders*: add each bucket folder, e.g. `/marketing`, `/finance`.
   - *ACLs → Permissions*: add one row per virtual path, e.g. `/marketing` → `*`.
     Paths without a row inherit the user's `/` permission (`list` by
     default), so users could see the bucket but not open files.

Create the group **before** the first user logs in. The hook assigns the group
by name, and SFTPGo's docs don't say what happens if it doesn't exist yet.

Changes to the group (new buckets, permissions) apply to every user straight
away. Users never need editing.

### 5. Test

```sh
docker compose logs -f ldap-auth
```

Log in at `https://<DOMAIN>:8443/web/client` with your LDAP username and
password. The log shows `login ok user='jdoe' ip=…` or `login failed …`.
`LDAP error …` means the hook couldn't reach the LDAP server or verify its
certificate (check `LDAP_URL`, `ldap-ca/ca.pem`, firewall). SFTPGo then
rejects the login.

## Operations

- **Disable a user:** in the admin UI, set the user's status to disabled.
  The hook returns existing users unchanged, so it stays disabled. Removing
  them from LDAP (or the filter group) also blocks login.
- **Local, non-LDAP users:** create them in the admin UI and tick
  *Advanced → Hooks → External auth disabled* for each.
- **Code changes:** `docker compose up -d --build ldap-auth`.
- **Tests:** `cd ldap-auth && pip install ldap3==2.9.1 && python -m unittest test_app.py`
  (runs against ldap3's in-memory mock directory, no real LDAP needed).

## Security notes

- The hook has no published port. Only containers on the `auth` network
  (just SFTPGo) can reach it, and requests without the right `X-Hook-Secret`
  get `403`.
- Passwords are never logged. Logs contain username, client IP and the result.
- Certificate and hostname verification can't be turned off. Fix the CA file
  instead.
- SFTPGo's built-in defender (brute-force protection) still applies, because
  it sees failed logins from the hook.
