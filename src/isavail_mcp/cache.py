"""Cache em SQLite das consultas ISAVAIL.

A validade de cada entrada depende da resposta:
  * status 2 (registrado): até a data de expiração do domínio;
  * status 6/7/9 (processo de liberação): até o fim do processo;
  * registrado e isento de pagamento: EXEMPT_TTL;
  * status 0 (disponível, domínio não existe): AVAILABLE_TTL;
  * demais (disponível, indisponível etc.): SHORT_TTL, pois podem mudar a qualquer momento;
  * status 8 (erro): nunca é guardado.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

# Brasil não tem horário de verão desde 2019; evita depender de tzdata no Alpine.
BRT = timezone(timedelta(hours=-3))

SCHEMA = """
CREATE TABLE IF NOT EXISTS domains (
    fqdn        TEXT PRIMARY KEY,
    status      INTEGER NOT NULL,
    result      TEXT    NOT NULL,   -- JSON da última resposta
    queried_at  REAL    NOT NULL,   -- epoch da última consulta ao Registro.br
    expires_at  REAL    NOT NULL,   -- epoch em que o cache deixa de valer
    first_seen  REAL    NOT NULL,
    query_count INTEGER NOT NULL DEFAULT 1,
    expiration_date TEXT,           -- 'YYYY-MM-DD' (só status 2; NULL se isento ou não registrado)
    nameservers     TEXT            -- 'ns1.x.br,ns2.x.br' (só status 2)
);
CREATE INDEX IF NOT EXISTS domains_expires ON domains(expires_at);
"""

# colunas acrescentadas depois da primeira versão (migração de bancos antigos)
EXTRA_COLUMNS = {"expiration_date": "TEXT", "nameservers": "TEXT"}
INDEXES = "CREATE INDEX IF NOT EXISTS domains_expiration_date ON domains(expiration_date);"


def _parse_date(value: str | None) -> float | None:
    """'2027-03-15' ou '2027-01-30 15:00:00' (horário de Brasília) -> epoch."""
    if not value:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(value.strip(), fmt).replace(tzinfo=BRT).timestamp()
        except ValueError:
            continue
    return None


def _iso_date(value: str | None) -> str | None:
    ts = _parse_date(value)
    return datetime.fromtimestamp(ts, BRT).date().isoformat() if ts else None


def compute_expiry(
    result: dict, now: float, short_ttl: float, exempt_ttl: float, available_ttl: float | None = None
) -> float | None:
    """Epoch até quando a resposta pode ser servida do cache; None = não guardar."""
    status = result.get("status")
    if status is None or status == 8 or "error" in result:
        return None
    if status == 2:
        exp = result.get("expiration_date")
        if exp == "isento de pagamento":
            return now + exempt_ttl
        ts = _parse_date(exp)
        return ts if ts and ts > now else now + short_ttl
    if status == 0 and available_ttl is not None:
        return now + available_ttl
    if status in (6, 7, 9):
        ts = _parse_date(result.get("release_end"))
        return ts if ts and ts > now else now + short_ttl
    return now + short_ttl


class DomainCache:
    def __init__(
        self,
        path: str,
        short_ttl: float = 300,
        exempt_ttl: float = 365 * 86400,
        available_ttl: float | None = 60 * 86400,
    ) -> None:
        self.path = path
        self.short_ttl = short_ttl
        self.exempt_ttl = exempt_ttl
        self.available_ttl = available_ttl
        self._lock = threading.Lock()
        d = os.path.dirname(os.path.abspath(path))
        os.makedirs(d, exist_ok=True)
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA busy_timeout=5000")
        self._db.executescript(SCHEMA)
        cols = {r[1] for r in self._db.execute("PRAGMA table_info(domains)")}
        for name, typ in EXTRA_COLUMNS.items():
            if name not in cols:
                self._db.execute(f"ALTER TABLE domains ADD COLUMN {name} {typ}")
        self._db.executescript(INDEXES)

    def get(self, fqdn: str, now: float | None = None) -> dict | None:
        now = time.time() if now is None else now
        with self._lock:
            row = self._db.execute(
                "SELECT result, queried_at, expires_at FROM domains WHERE fqdn = ? AND expires_at > ?",
                (fqdn, now),
            ).fetchone()
        if not row:
            return None
        result = json.loads(row[0])
        result["cached"] = True
        result["cached_at"] = datetime.fromtimestamp(row[1], BRT).isoformat(timespec="seconds")
        result["cache_expires_at"] = datetime.fromtimestamp(row[2], BRT).isoformat(timespec="seconds")
        return result

    def put(self, fqdn: str, result: dict, now: float | None = None) -> float | None:
        now = time.time() if now is None else now
        expires = compute_expiry(result, now, self.short_ttl, self.exempt_ttl, self.available_ttl)
        if expires is None:
            return None
        registered = result.get("status") == 2
        exp_date = _iso_date(result.get("expiration_date")) if registered else None
        ns = ",".join(result.get("nameservers") or []) if registered else None
        with self._lock:
            self._db.execute(
                """INSERT INTO domains (fqdn, status, result, queried_at, expires_at, first_seen,
                                        expiration_date, nameservers)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(fqdn) DO UPDATE SET
                     status = excluded.status, result = excluded.result,
                     queried_at = excluded.queried_at, expires_at = excluded.expires_at,
                     expiration_date = excluded.expiration_date, nameservers = excluded.nameservers,
                     query_count = domains.query_count + 1""",
                (fqdn, result["status"], json.dumps(result, ensure_ascii=False), now, expires, now,
                 exp_date, ns or None),
            )
        return expires

    def close(self) -> None:
        with self._lock:
            self._db.close()
