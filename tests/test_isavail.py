"""Testes com um servidor ISAVAIL falso em UDP local."""

import socket
import threading

import pytest

from isavail_mcp.protocol import AvailClient, build_result, parse_packet

COOKIE = "8a6e52837fc2c68f7a4a"

RESPONSES = {
    "livre.com.br": "ST 0 {qid}\r\nlivre.com.br",
    "tickets.com.br": "ST 1 {qid}\r\ntickets.com.br\r\n2567849|2567856",
    "registro.br": "ST 2 {qid}\r\nregistro.br\r\n0|published|a.dns.br|b.dns.br\r\nblog|wiki",
    "example.eng.br": "ST 2 {qid}\r\nexample.eng.br\r\n2027-03-15|published|ns1.x.br\r\n",
    "reservado.com.br": "ST 3 {qid}\r\nreservado.com.br\r\nreserved CG\r\nagr|art",
    "liberacao.com.br": "ST 7 {qid}\r\nliberacao.com.br\r\n2027-01-15 15:00:00|2027-01-30 15:00:00\r\n11|22",
    "leilao.com.br": "ST 9 {qid}\r\nleilao.com.br\r\n2027-01-15 15:00:00|2027-01-22 15:00:00|2027-01-25 15:00:00\r\n5|6",
    "acentuação.com.br": "ST 0 {qid}\r\nxn--acentuao-0wa6g.com.br|acentuação.com.br",
}


class FakeServer:
    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.queries = []
        self.drop_first = False
        self.rate_limit_next = 0
        threading.Thread(target=self.loop, daemon=True).start()

    def loop(self):
        while True:
            data, addr = self.sock.recvfrom(512)
            q = data.decode("iso-8859-1")
            self.queries.append(q)
            if self.drop_first:
                self.drop_first = False
                continue
            ver, cookie, lang, qid, fqdn, *_ = q.split()
            if cookie == COOKIE and self.rate_limit_next > 0:
                self.rate_limit_next -= 1
                out = "% Copyright registro.br\r\nST 8\r\ntaxa máxima de consultas excedida"
                self.sock.sendto(out.encode("iso-8859-1"), addr)
                continue
            if cookie != COOKIE:
                out = f"CK {COOKIE} {qid}"
            else:
                body = RESPONSES.get(fqdn, "ST 4 {qid}\r\n" + fqdn + "\r\ninvalid")
                out = "% Copyright registro.br\r\n" + body.format(qid=qid)
            self.sock.sendto(out.encode("iso-8859-1"), addr)


@pytest.fixture(scope="module")
def server():
    return FakeServer()


@pytest.fixture
def client(server):
    return AvailClient(server="127.0.0.1", port=server.port, timeout=0.5)


def test_cookie_handshake_then_available(client, server):
    r = client.query("LIVRE.com.br.")
    assert r.status == 0 and r.available and r.fqdn == "livre.com.br"
    assert client._cookie == COOKIE
    assert server.queries[-1].split()[1] == COOKIE


def test_registered(client):
    r = client.query("registro.br")
    assert r.status == 2 and not r.available
    assert r.expiration_date == "isento de pagamento"
    assert r.nameservers == ["a.dns.br", "b.dns.br"]
    assert r.suggestions == ["blog.br", "wiki.br"]


def test_registered_no_suggestions(client):
    r = client.query("example.eng.br")
    assert r.expiration_date == "2027-03-15" and r.suggestions == []


def test_tickets_unavailable_release_auction(client):
    assert client.query("tickets.com.br").tickets == [2567849, 2567856]
    r = client.query("reservado.com.br")
    assert r.status == 3 and r.message == "reserved CG"
    r = client.query("liberacao.com.br")
    assert r.available and r.release_end == "2027-01-30 15:00:00" and r.tickets == [11, 22]
    r = client.query("leilao.com.br")
    assert r.status == 9 and r.accepting_tickets_until == "2027-01-25 15:00:00"


def test_idn(client):
    r = client.query("acentuação.com.br")
    assert r.fqdn == "acentuação.com.br" and r.fqdn_ace == "xn--acentuao-0wa6g.com.br"


def test_retry_after_packet_loss(client, server):
    client.query("livre.com.br")
    server.drop_first = True
    assert client.query("livre.com.br").status == 0


def test_error_status_without_qid():
    raw = parse_packet(b"% Copyright registro.br\r\nST 8\r\nQuery rate limit exceeded\r\n")
    r = build_result(raw, "x.com.br")
    assert r.status == 8 and r.message == "Query rate limit exceeded"


async def test_mcp_tools(server, monkeypatch, tmp_path):
    from isavail_mcp import server as srv

    from isavail_mcp.cache import DomainCache

    monkeypatch.setattr(srv, "client", AvailClient(server="127.0.0.1", port=server.port, timeout=0.5))
    monkeypatch.setattr(srv, "cache", DomainCache(str(tmp_path / "c.sqlite")))
    r = await srv.check_domain_br("https://www.livre.com.br/")
    assert r["available"] is True and r["cached"] is False
    n = len(server.queries)
    r = await srv.check_domain_br("registro.br", suggest=False)
    assert "suggestions" not in r and r["cached"] is False
    r = await srv.check_domain_br("registro.br")
    assert r["cached"] is True and r["suggestions"] == ["blog.br", "wiki.br"]
    assert len(server.queries) == n + 1  # segunda vez veio do cache
    r = await srv.check_domain_br("registro.br", refresh=True)
    assert r["cached"] is False and len(server.queries) == n + 2
    r = await srv.check_domain_br("google.com")
    assert "error" in r
    r = await srv.check_domains_br(["livre.com.br", "registro.br", "livre.com.br"])
    assert r["available"] == ["livre.com.br"] and len(r["results"]) == 2
    tools = {t.name for t in await srv.mcp.list_tools()}
    assert tools == {"check_domain_br", "check_domains_br", "enqueue_domains", "get_batch"}


def test_cache_expiry_rules(tmp_path):
    from datetime import datetime

    from isavail_mcp.cache import BRT, DomainCache

    c = DomainCache(str(tmp_path / "c.sqlite"), short_ttl=300)
    now = datetime(2026, 12, 20, 12, 0, tzinfo=BRT).timestamp()
    reg = {"fqdn": "a.com.br", "status": 2, "expiration_date": "2027-03-15"}
    exp = c.put("a.com.br", reg, now=now)
    assert exp == datetime(2027, 3, 15, tzinfo=BRT).timestamp()
    assert c.get("a.com.br", now=exp - 1)["cached"] is True
    assert c.get("a.com.br", now=exp) is None  # expira no dia da expiração do domínio

    assert c.put("b.com.br", {"status": 0}, now=now) == now + 60 * 86400  # não existe: 60 dias
    assert c.put("t.com.br", {"status": 1}, now=now) == now + 300  # disponível c/ tickets: curto
    assert c.put("c.com.br", {"status": 8, "message": "rate"}, now=now) is None
    assert c.get("c.com.br", now=now) is None
    ex = c.put("registro.br", {"status": 2, "expiration_date": "isento de pagamento"}, now=now)
    assert ex == now + 365 * 86400
    rel = {"status": 7, "release_end": "2027-01-30 15:00:00"}
    assert c.put("d.com.br", rel, now=now) == datetime(2027, 1, 30, 15, tzinfo=BRT).timestamp()
    # domínio já vencido no Registro.br: não confia na data, usa TTL curto
    assert c.put("e.com.br", {"status": 2, "expiration_date": "2025-01-01"}, now=now) == now + 300
    c.put("a.com.br", reg, now=now + 10)
    assert c._db.execute("SELECT query_count FROM domains WHERE fqdn='a.com.br'").fetchone()[0] == 2


def test_cache_columns_and_migration(tmp_path):
    import sqlite3

    from isavail_mcp.cache import DomainCache

    path = str(tmp_path / "old.sqlite")
    old = sqlite3.connect(path)
    old.executescript(
        "CREATE TABLE domains (fqdn TEXT PRIMARY KEY, status INTEGER NOT NULL, result TEXT NOT NULL,"
        " queried_at REAL NOT NULL, expires_at REAL NOT NULL, first_seen REAL NOT NULL,"
        " query_count INTEGER NOT NULL DEFAULT 1);"
    )
    old.close()
    c = DomainCache(path)  # migra o banco da versão anterior
    c.put("a.com.br", {"status": 2, "expiration_date": "2099-03-15", "nameservers": ["ns1.a.br", "ns2.a.br"]})
    c.put("registro.br", {"status": 2, "expiration_date": "isento de pagamento", "nameservers": ["a.dns.br"]})
    c.put("livre.com.br", {"status": 0})
    rows = dict(
        (r[0], r[1:]) for r in c._db.execute("SELECT fqdn, expiration_date, nameservers FROM domains")
    )
    assert rows["a.com.br"] == ("2099-03-15", "ns1.a.br,ns2.a.br")
    assert rows["registro.br"] == (None, "a.dns.br")
    assert rows["livre.com.br"] == (None, None)
    # domínio deixou de existir: colunas voltam a NULL
    c.put("a.com.br", {"status": 0})
    assert c._db.execute("SELECT expiration_date, nameservers FROM domains WHERE fqdn='a.com.br'").fetchone() == (None, None)


async def test_queue_with_rate_limit(server, monkeypatch, tmp_path):
    import asyncio

    from isavail_mcp import server as srv
    from isavail_mcp.cache import DomainCache

    monkeypatch.setattr(srv, "client", AvailClient(server="127.0.0.1", port=server.port, timeout=0.5))
    monkeypatch.setattr(srv, "cache", DomainCache(str(tmp_path / "q.sqlite")))
    monkeypatch.setattr(srv, "RATE_PER_SEC", 0)
    monkeypatch.setattr(srv, "BACKOFF_MIN", 0.2)
    monkeypatch.setattr(srv, "_worker", None)
    client_ok = srv.client.query("livre.com.br")  # garante cookie antes do rate limit
    assert client_ok.status == 0
    server.rate_limit_next = 2  # duas respostas "taxa excedida" antes de voltar ao normal

    r = await srv.enqueue_domains(["livre.com.br", "registro.br", "tickets.com.br", "google.com", "livre.com.br"])
    assert r["queued"] == 3 and r["invalid"] == ["google.com"]
    batch = r["batch"]
    again = await srv.enqueue_domains(["registro.br"], batch=batch)
    assert again["queued"] == 0  # já está no lote

    for _ in range(100):
        b = await srv.get_batch(batch, only_available=False)
        if b["pending"] == 0:
            break
        await asyncio.sleep(0.1)
    assert b["pending"] == 0 and b["done"] == 3 and b["errors"] == 0
    assert {x["fqdn"] for x in b["results"]} == {"livre.com.br", "registro.br", "tickets.com.br"}
    avail = await srv.get_batch(batch)
    assert {x["fqdn"] for x in avail["results"]} == {"livre.com.br", "tickets.com.br"}
    assert server.rate_limit_next == 0  # o worker passou pelo limite e seguiu
    page = await srv.get_batch(batch, only_available=False, limit=1, offset=1)
    assert page["matching"] == 3 and page["returned"] == 1 and page["results"][0]["fqdn"] == "registro.br"
    assert (await srv.get_batch("nao-existe"))["error"]
    srv._worker.cancel()


def test_batch_large_without_temp_files(tmp_path, monkeypatch):
    """Lote grande não pode depender de arquivo temporário (rootfs somente leitura no pod)."""
    import os

    from isavail_mcp.cache import DomainCache

    monkeypatch.setenv("SQLITE_TMPDIR", "/nonexistent-readonly")
    c = DomainCache(str(tmp_path / "big.sqlite"))
    assert c._db.execute("PRAGMA temp_store").fetchone()[0] == 2  # MEMORY
    c._db.execute("PRAGMA cache_size=-64")  # força estouro do cache como em produção
    c.enqueue("B", [f"d{i}.com.br" for i in range(150000)])
    for i in range(0, 300, 3):
        c.put(f"d{i}.com.br", {"fqdn": f"d{i}.com.br", "status": 0, "available": True})
        c._db.execute("UPDATE queue SET state='done' WHERE fqdn=?", (f"d{i}.com.br",))
    b = c.batch("B", only_available=True, limit=5)
    assert b["pending"] == 150000 - 100 and b["matching"] == 100 and len(b["results"]) == 5
