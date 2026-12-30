"""Database connectors. Drivers are imported lazily so the rest of the package (and tests) work without them.

Both connectors take positional parameters as a list; the SQL must use the dialect's placeholder
(``:1, :2`` for Oracle, ``%s`` for StarRocks), see ``Dialect.param``.
"""
from __future__ import annotations

import logging
import threading
from typing import Any, Iterator, List, Optional, Sequence, Tuple

from .config import OracleConn, StarRocksConn
from .dialects import ORACLE, STARROCKS, Dialect

log = logging.getLogger(__name__)

Rows = List[Tuple[Any, ...]]


class Connector:
    dialect: Dialect

    def query(self, sql: str, params: Optional[Sequence[Any]] = None) -> Tuple[List[str], Rows]:
        raise NotImplementedError

    def iter_rows(self, sql: str, params: Optional[Sequence[Any]] = None, batch: int = 10_000) -> Iterator[Tuple[Any, ...]]:
        raise NotImplementedError

    def scalar(self, sql: str, params: Optional[Sequence[Any]] = None) -> Any:
        _, rows = self.query(sql, params)
        return rows[0][0] if rows else None

    def close(self) -> None:
        pass


class OracleConnector(Connector):
    dialect = ORACLE

    def __init__(self, cfg: OracleConn):
        import oracledb

        if cfg.thick_mode:
            oracledb.init_oracle_client(lib_dir=cfg.lib_dir)
        oracledb.defaults.fetch_lobs = False      # CLOB -> str, BLOB -> bytes
        oracledb.defaults.fetch_decimals = True   # NUMBER -> Decimal, no float rounding
        self._lock = threading.Lock()
        self.conn = oracledb.connect(user=cfg.user, password=cfg.password, dsn=cfg.dsn)
        with self.conn.cursor() as cur:
            cur.execute("ALTER SESSION SET TIME_ZONE = 'UTC'")

    def query(self, sql, params=None):
        log.debug("oracle: %s %s", sql, params)
        with self._lock, self.conn.cursor() as cur:
            cur.arraysize = 10_000
            cur.execute(sql, list(params or []))
            cols = [d[0] for d in cur.description] if cur.description else []
            return cols, cur.fetchall() if cur.description else []

    def iter_rows(self, sql, params=None, batch=10_000):
        log.debug("oracle(stream): %s %s", sql, params)
        with self._lock, self.conn.cursor() as cur:
            cur.arraysize = batch
            cur.execute(sql, list(params or []))
            while True:
                rows = cur.fetchmany(batch)
                if not rows:
                    return
                yield from rows

    def current_scn(self) -> Optional[int]:
        for sql in (
            "SELECT CURRENT_SCN FROM V$DATABASE",
            "SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER FROM DUAL",
        ):
            try:
                return int(self.scalar(sql))
            except Exception as exc:  # privilege missing -> try next
                log.debug("SCN lookup failed with %s: %s", sql, exc)
        return None

    def close(self):
        self.conn.close()


class StarRocksConnector(Connector):
    dialect = STARROCKS

    def __init__(self, cfg: StarRocksConn):
        import pymysql

        self._pymysql = pymysql
        self._lock = threading.Lock()
        self.catalog = cfg.catalog
        self.conn = pymysql.connect(
            host=cfg.host, port=int(cfg.port), user=cfg.user, password=cfg.password,
            charset="utf8mb4", autocommit=True,
        )
        with self.conn.cursor() as cur:
            # timestamptz values are rendered in the session time zone -> compare in UTC
            cur.execute("SET time_zone = '+00:00'")

    def query(self, sql, params=None):
        log.debug("starrocks: %s %s", sql, params)
        with self._lock, self.conn.cursor() as cur:
            cur.execute(sql, tuple(params) if params else None)
            cols = [d[0] for d in cur.description] if cur.description else []
            return cols, list(cur.fetchall()) if cur.description else []

    def iter_rows(self, sql, params=None, batch=10_000):
        log.debug("starrocks(stream): %s %s", sql, params)
        with self._lock, self.conn.cursor(self._pymysql.cursors.SSCursor) as cur:
            cur.execute(sql, tuple(params) if params else None)
            while True:
                rows = cur.fetchmany(batch)
                if not rows:
                    return
                yield from rows

    def close(self):
        self.conn.close()
