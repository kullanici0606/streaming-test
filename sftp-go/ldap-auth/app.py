"""SFTPGo external auth hook: LDAP login with the user's own credentials.

No service account: the hook binds to LDAP directly as the user, using
LDAP_BIND_TEMPLATE (e.g. "{username}@corp.example" or
"uid={username},ou=people,dc=example,dc=com").

SFTPGo POSTs {"username", "password", "ip", "protocol", "user", ...} to /auth.
On success we answer 200 with an SFTPGo user; any other status is a failed login.
"""

import hmac
import json
import logging
import os
import re
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import ldap3
from ldap3.core.exceptions import LDAPException
from ldap3.utils.conv import escape_filter_chars
from ldap3.utils.dn import escape_rdn

log = logging.getLogger("ldap-auth")

# Conservative on purpose: covers sAMAccountName/uid style names and keeps
# anything odd out of bind DNs and filters.
USERNAME_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
MAX_BODY = 64 * 1024


class Config:
    def __init__(self, env):
        self.url = env.get("LDAP_URL", "")
        self.bind_template = env.get("LDAP_BIND_TEMPLATE", "")
        self.base_dn = env.get("LDAP_BASE_DN", "")
        self.user_filter = env.get("LDAP_USER_FILTER", "")
        self.starttls = env.get("LDAP_STARTTLS", "0").lower() in ("1", "true", "yes")
        self.ca_file = env.get("LDAP_CA_FILE", "") or None
        self.timeout = int(env.get("LDAP_TIMEOUT", "10"))
        self.team_group = env.get("SFTPGO_TEAM_GROUP", "team")
        self.root_permissions = [
            p.strip() for p in env.get("SFTPGO_ROOT_PERMISSIONS", "list").split(",") if p.strip()
        ]
        self.home_base = env.get("SFTPGO_HOME_BASE", "/srv/sftpgo/data").rstrip("/")
        self.secret = env.get("HOOK_SECRET", "")
        self.listen_port = int(env.get("LISTEN_PORT", "9000"))

        if not self.url.startswith(("ldap://", "ldaps://")):
            raise ValueError("LDAP_URL must start with ldap:// or ldaps://")
        if "{username}" not in self.bind_template:
            raise ValueError("LDAP_BIND_TEMPLATE must contain {username}")
        if self.user_filter and ("{username}" not in self.user_filter or not self.base_dn):
            raise ValueError("LDAP_USER_FILTER needs {username} and LDAP_BASE_DN")
        if self.ca_file and not os.path.isfile(self.ca_file):
            raise ValueError(f"LDAP_CA_FILE {self.ca_file} does not exist")
        if not self.root_permissions:
            raise ValueError("SFTPGO_ROOT_PERMISSIONS must not be empty")

    @property
    def is_dn_template(self):
        # "uid={username},ou=..." is a DN; "{username}@domain" / "DOMAIN\{username}" are not
        return "=" in self.bind_template

    def bind_name(self, username):
        value = escape_rdn(username) if self.is_dn_template else username
        return self.bind_template.replace("{username}", value)


def make_server(cfg):
    tls = ldap3.Tls(validate=ssl.CERT_REQUIRED, ca_certs_file=cfg.ca_file)
    return ldap3.Server(
        cfg.url,
        use_ssl=cfg.url.startswith("ldaps://"),
        tls=tls,
        connect_timeout=cfg.timeout,
        get_info=ldap3.NONE,
    )


def ldap_login(cfg, server, username, password, strategy=ldap3.SYNC):
    """Bind as the user; optionally require the user to match LDAP_USER_FILTER."""
    conn = ldap3.Connection(
        server,
        user=cfg.bind_name(username),
        password=password,
        authentication=ldap3.SIMPLE,
        receive_timeout=cfg.timeout,
        client_strategy=strategy,
        raise_exceptions=False,
    )
    try:
        conn.open()
        if cfg.starttls and not conn.start_tls():
            raise LDAPException("StartTLS failed")
        if not conn.bind():
            return False
        if cfg.user_filter:
            search_filter = cfg.user_filter.replace("{username}", escape_filter_chars(username))
            conn.search(cfg.base_dn, search_filter, search_scope=ldap3.SUBTREE,
                        attributes=[], size_limit=2)
            return len(conn.entries) == 1
        return True
    finally:
        conn.unbind()


def new_user(cfg, username):
    return {
        "status": 1,
        "username": username,
        "home_dir": f"{cfg.home_base}/{username}",
        "permissions": {"/": cfg.root_permissions},
        "groups": [{"name": cfg.team_group, "type": 1}],  # 1 = primary group
    }


def authenticate(cfg, request, login):
    """Return the SFTPGo user to send back, or None if the login is rejected.

    `login(username, password) -> bool` does the LDAP part.
    """
    username = str(request.get("username") or "").strip().lower()
    password = request.get("password") or ""
    # An empty password would turn into an unauthenticated bind, which some
    # servers accept as anonymous: never let it reach LDAP.
    if not password or not USERNAME_RE.match(username):
        return None
    if not login(username, password):
        return None

    existing = request.get("user")
    if isinstance(existing, str):
        existing = json.loads(existing) if existing else None
    if existing:
        # Keep whatever the admin changed (status, groups, permissions...).
        return existing
    return new_user(cfg, username)


class Handler(BaseHTTPRequestHandler):
    cfg = None
    server_obj = None

    def log_message(self, fmt, *args):  # silence default access log
        pass

    def _reply(self, status, body=None):
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/healthz":
            return self._reply(200, {"status": "ok"})
        return self._reply(404)

    def do_POST(self):
        cfg = self.cfg
        if self.path != "/auth":
            return self._reply(404)
        if cfg.secret and not hmac.compare_digest(
                self.headers.get("X-Hook-Secret", ""), cfg.secret):
            log.warning("rejected request with missing/wrong X-Hook-Secret from %s",
                        self.client_address[0])
            return self._reply(403)
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0 or length > MAX_BODY:
            return self._reply(400)
        try:
            request = json.loads(self.rfile.read(length))
        except ValueError:
            return self._reply(400)

        username = request.get("username")
        ip = request.get("ip")
        try:
            user = authenticate(
                cfg, request,
                lambda u, p: ldap_login(cfg, self.server_obj, u, p))
        except (LDAPException, OSError, ValueError) as exc:
            log.error("LDAP error for user=%r ip=%s: %s", username, ip, exc)
            return self._reply(503)

        if user is None:
            log.info("login failed user=%r ip=%s", username, ip)
            return self._reply(401)
        log.info("login ok user=%r ip=%s", user["username"], ip)
        return self._reply(200, user)


def main():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")
    try:
        cfg = Config(os.environ)
    except ValueError as exc:
        log.error("config error: %s", exc)
        sys.exit(1)
    if not cfg.secret:
        log.warning("HOOK_SECRET is empty: any container on the network can query this hook")
    Handler.cfg = cfg
    Handler.server_obj = make_server(cfg)
    httpd = ThreadingHTTPServer(("0.0.0.0", cfg.listen_port), Handler)
    httpd.daemon_threads = True
    log.info("listening on :%d, LDAP %s, bind template %s",
             cfg.listen_port, cfg.url, cfg.bind_template)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
