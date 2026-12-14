"""Tests against ldap3's in-memory mock directory and a live HTTP server.

Run: python -m unittest test_app.py   (needs ldap3)
"""

import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

import ldap3

import app

BASE = {
    "LDAP_URL": "ldaps://ldap.example.com:636",
    "LDAP_BIND_TEMPLATE": "uid={username},ou=people,dc=example,dc=com",
}
TEAM = "cn=s3-team,ou=groups,dc=example,dc=com"


def mock_server():
    server = ldap3.Server("mock")
    seed = ldap3.Connection(server, user="cn=seed", password="x",
                            client_strategy=ldap3.MOCK_SYNC)
    seed.strategy.add_entry("uid=alice,ou=people,dc=example,dc=com", {
        "objectClass": ["inetOrgPerson"], "uid": "alice",
        "userPassword": "alice-pw", "memberOf": [TEAM]})
    seed.strategy.add_entry("uid=bob,ou=people,dc=example,dc=com", {
        "objectClass": ["inetOrgPerson"], "uid": "bob",
        "userPassword": "bob-pw", "memberOf": []})
    return server


def make_login(cfg):
    server = mock_server()
    return lambda u, p: app.ldap_login(cfg, server, u, p, strategy=ldap3.MOCK_SYNC)


class ConfigTest(unittest.TestCase):
    def test_requires_placeholder(self):
        with self.assertRaises(ValueError):
            app.Config({**BASE, "LDAP_BIND_TEMPLATE": "uid=x,dc=example"})

    def test_filter_needs_base_dn(self):
        with self.assertRaises(ValueError):
            app.Config({**BASE, "LDAP_USER_FILTER": "(uid={username})"})

    def test_bind_names(self):
        self.assertEqual(app.Config(BASE).bind_name("alice"),
                         "uid=alice,ou=people,dc=example,dc=com")
        upn = app.Config({**BASE, "LDAP_BIND_TEMPLATE": "{username}@corp.example"})
        self.assertEqual(upn.bind_name("alice"), "alice@corp.example")


class AuthenticateTest(unittest.TestCase):
    def setUp(self):
        self.cfg = app.Config(BASE)
        self.login = make_login(self.cfg)

    def auth(self, **req):
        return app.authenticate(self.cfg, req, self.login)

    def test_good_password_creates_user(self):
        user = self.auth(username="alice", password="alice-pw")
        self.assertEqual(user, {
            "status": 1, "username": "alice", "home_dir": "/srv/sftpgo/data/alice",
            "permissions": {"/": ["list"]}, "groups": [{"name": "team", "type": 1}]})

    def test_username_is_lowercased(self):
        self.assertEqual(self.auth(username="Alice", password="alice-pw")["username"], "alice")

    def test_wrong_password(self):
        self.assertIsNone(self.auth(username="alice", password="nope"))

    def test_unknown_user(self):
        self.assertIsNone(self.auth(username="carol", password="x"))

    def test_empty_password_never_reaches_ldap(self):
        called = []
        app.authenticate(self.cfg, {"username": "alice", "password": ""},
                         lambda u, p: called.append(u) or True)
        self.assertEqual(called, [])

    def test_rejects_injection_like_usernames(self):
        for name in ["alice,ou=x", "*", "al)(uid=*", "a b", "", "x" * 65]:
            self.assertIsNone(self.auth(username=name, password="alice-pw"), name)

    def test_existing_user_returned_unchanged(self):
        existing = {"id": 7, "status": 0, "username": "alice", "permissions": {"/": ["*"]}}
        self.assertEqual(self.auth(username="alice", password="alice-pw", user=existing),
                         existing)
        self.assertEqual(self.auth(username="alice", password="alice-pw",
                                   user=json.dumps(existing)), existing)

    def test_user_filter_restricts_to_group(self):
        cfg = app.Config({**BASE, "LDAP_BASE_DN": "dc=example,dc=com",
                          "LDAP_USER_FILTER": f"(&(uid={{username}})(memberOf={TEAM}))"})
        login = make_login(cfg)
        self.assertIsNotNone(app.authenticate(cfg, {"username": "alice", "password": "alice-pw"}, login))
        self.assertIsNone(app.authenticate(cfg, {"username": "bob", "password": "bob-pw"}, login))


class HttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cfg = app.Config({**BASE, "HOOK_SECRET": "s3cret"})
        server = mock_server()

        class H(app.Handler):
            pass
        H.cfg = cfg
        H.server_obj = server
        # route the handler's LDAP calls through the mock strategy
        orig = app.ldap_login
        app.ldap_login = lambda c, s, u, p, strategy=None: orig(c, s, u, p, ldap3.MOCK_SYNC)
        cls.restore = lambda: setattr(app, "ldap_login", orig)
        cls.httpd = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.httpd.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.restore()

    def post(self, body, secret="s3cret"):
        req = urllib.request.Request(self.url + "/auth", data=json.dumps(body).encode(),
                                     headers={"X-Hook-Secret": secret})
        try:
            with urllib.request.urlopen(req) as r:
                return r.status, json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            e.close()
            return e.code, None

    def test_ok(self):
        status, user = self.post({"username": "alice", "password": "alice-pw", "ip": "1.2.3.4"})
        self.assertEqual((status, user["username"]), (200, "alice"))

    def test_bad_password(self):
        self.assertEqual(self.post({"username": "alice", "password": "x"})[0], 401)

    def test_wrong_secret(self):
        self.assertEqual(self.post({"username": "alice", "password": "alice-pw"}, "no")[0], 403)

    def test_healthz(self):
        with urllib.request.urlopen(self.url + "/healthz") as r:
            self.assertEqual(r.status, 200)


if __name__ == "__main__":
    unittest.main()
