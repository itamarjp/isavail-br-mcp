"""Servidor MCP que consulta a disponibilidade de domínios .br via ISAVAIL."""

from __future__ import annotations

import argparse
import asyncio
import os
import logging
import re
import secrets
import time
from typing import Annotated, Any

from pydantic import Field
from starlette.requests import Request
from starlette.responses import JSONResponse

from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations

from .cache import DomainCache
from .protocol import DEFAULT_PORT, DEFAULT_SERVER, AvailClient, IsAvailError

MAX_BATCH = int(os.getenv("ISAVAIL_MAX_BATCH", "20"))
CACHE_TTL = float(os.getenv("ISAVAIL_CACHE_TTL", "300"))
AVAILABLE_TTL_DAYS = float(os.getenv("ISAVAIL_AVAILABLE_TTL_DAYS", "60"))
MAX_ENQUEUE = int(os.getenv("ISAVAIL_MAX_ENQUEUE", "1000"))
QUEUE_MAX = int(os.getenv("ISAVAIL_QUEUE_MAX", "200000"))
BACKOFF_MIN = float(os.getenv("ISAVAIL_BACKOFF_MIN", "60"))
BACKOFF_MAX = float(os.getenv("ISAVAIL_BACKOFF_MAX", "900"))
DB_PATH = os.getenv("ISAVAIL_DB", "isavail-cache.sqlite")
RATE_PER_SEC = float(os.getenv("ISAVAIL_RATE_PER_SEC", "1"))

_DOMAIN_RE = re.compile(r"^(?=.{4,253}$)([^\s.|]{1,63}\.)+br$", re.IGNORECASE)

client = AvailClient(
    server=os.getenv("ISAVAIL_SERVER", DEFAULT_SERVER),
    port=int(os.getenv("ISAVAIL_PORT", str(DEFAULT_PORT))),
    lang=0 if os.getenv("ISAVAIL_LANG", "PT").upper() == "EN" else 1,
    timeout=float(os.getenv("ISAVAIL_TIMEOUT", "3")),
    cookie_file=os.getenv("ISAVAIL_COOKIE_FILE") or None,
)

cache = DomainCache(DB_PATH, short_ttl=CACHE_TTL, available_ttl=AVAILABLE_TTL_DAYS * 86400)
_rate_lock = asyncio.Lock()
_next_slot = 0.0
_worker: asyncio.Task | None = None
log = logging.getLogger("isavail_mcp.queue")


async def _throttle() -> None:
    """Espaça as consultas ao Registro.br (o servidor deles limita a taxa)."""
    global _next_slot
    if RATE_PER_SEC <= 0:
        return
    async with _rate_lock:
        now = time.monotonic()
        wait = _next_slot - now
        _next_slot = max(now, _next_slot) + 1.0 / RATE_PER_SEC
    if wait > 0:
        await asyncio.sleep(wait)


def _normalize(domain: str) -> str:
    d = domain.strip().lower().rstrip(".")
    d = re.sub(r"^https?://", "", d).split("/")[0]
    if d.startswith("www."):
        d = d[4:]
    if not _DOMAIN_RE.match(d):
        raise ValueError(f"'{domain}' não é um domínio .br válido (ex.: exemplo.com.br)")
    return d


def _view(result: dict[str, Any], suggest: bool) -> dict[str, Any]:
    if not suggest and "suggestions" in result:
        result = {k: v for k, v in result.items() if k != "suggestions"}
    return result


async def _lookup(domain: str, suggest: bool, refresh: bool = False) -> dict[str, Any]:
    try:
        fqdn = _normalize(domain)
    except ValueError as e:
        return {"fqdn": domain, "error": str(e)}
    if not refresh:
        hit = await asyncio.to_thread(cache.get, fqdn)
        if hit:
            return _view(hit, suggest)
    await _throttle()
    try:
        # sempre pede sugestões, para o cache servir os dois casos
        result = (await asyncio.to_thread(client.query, fqdn, True)).to_dict()
    except (IsAvailError, OSError) as e:
        return {"fqdn": fqdn, "error": str(e)}
    await asyncio.to_thread(cache.put, fqdn, result)
    result["cached"] = False
    return _view(result, suggest)


mcp = MCPServer(
    name="isavail-br",
    title="Disponibilidade de domínios .br",
    instructions=(
        "Consulta em tempo real se domínios .br estão disponíveis para registro no "
        "Registro.br (protocolo ISAVAIL). Use check_domain_br para um domínio e "
        "check_domains_br para vários. 'available' = pode ser registrado agora."
    ),
    version="0.1.0",
)

_RO = ToolAnnotations(readOnlyHint=True, openWorldHint=True, idempotentHint=True)


@mcp.tool(annotations=_RO)
async def check_domain_br(
    domain: Annotated[str, Field(description="Domínio .br, ex.: minhaempresa.com.br")],
    suggest: Annotated[bool, Field(description="Pedir sugestões de outras categorias .br")] = True,
    refresh: Annotated[bool, Field(description="Ignorar o cache e consultar o Registro.br agora")] = False,
) -> dict[str, Any]:
    """Verifica se um domínio .br está disponível para registro.

    Retorna status (0 disponível, 1 disponível com tickets concorrentes, 2 registrado,
    3 indisponível, 4 consulta inválida, 5 aguardando liberação, 6/7 em processo de
    liberação, 8 erro, 9 liberação competitiva), e conforme o caso data de expiração,
    nameservers, tickets, datas do processo de liberação e sugestões.
    Respostas vêm de cache (campo cached=true) até a expiração do domínio, se registrado;
    use refresh=true para forçar nova consulta.
    """
    return await _lookup(domain, suggest, refresh)


@mcp.tool(annotations=_RO)
async def check_domains_br(
    domains: Annotated[list[str], Field(description=f"Lista de domínios .br (máx. {MAX_BATCH})")],
    suggest: Annotated[bool, Field(description="Pedir sugestões de outras categorias .br")] = False,
    refresh: Annotated[bool, Field(description="Ignorar o cache e consultar o Registro.br agora")] = False,
) -> dict[str, Any]:
    """Verifica vários domínios .br de uma vez. Útil para comparar variações de nome."""
    uniq = list(dict.fromkeys(d for d in domains if d.strip()))
    if len(uniq) > MAX_BATCH:
        return {"error": f"no máximo {MAX_BATCH} domínios por chamada", "received": len(uniq)}
    results = [await _lookup(d, suggest, refresh) for d in uniq]
    return {
        "results": results,
        "available": [r["fqdn"] for r in results if r.get("available")],
    }


async def _queue_worker() -> None:
    """Consome a fila no ritmo de RATE_PER_SEC; recua quando o Registro.br limita a taxa."""
    backoff = 0.0
    while True:
        try:
            item = await asyncio.to_thread(cache.next_pending)
            if item is None:
                await asyncio.sleep(2)
                continue
            item_id, fqdn, attempts = item
            if await asyncio.to_thread(cache.get, fqdn):
                await asyncio.to_thread(cache.finish, item_id)
                continue
            await _throttle()
            try:
                result = (await asyncio.to_thread(client.query, fqdn, True)).to_dict()
            except (IsAvailError, OSError) as e:
                give_up = attempts + 1 >= 5
                await asyncio.to_thread(cache.finish, item_id, str(e), not give_up)
                await asyncio.sleep(10)
                continue
            if result.get("status") == 8:
                # taxa excedida: o item continua pendente e a fila espera
                backoff = min(max(backoff * 2, BACKOFF_MIN), BACKOFF_MAX)
                log.warning("Registro.br limitou a taxa (%s); pausando %.0fs", result.get("message"), backoff)
                await asyncio.sleep(backoff)
                continue
            backoff = 0.0
            await asyncio.to_thread(cache.put, fqdn, result)
            await asyncio.to_thread(cache.finish, item_id)
        except asyncio.CancelledError:
            raise
        except Exception:  # nunca deixar o worker morrer
            log.exception("erro no worker da fila")
            await asyncio.sleep(10)


def _ensure_worker() -> None:
    global _worker
    if _worker is None or _worker.done():
        _worker = asyncio.get_running_loop().create_task(_queue_worker())


@mcp.tool(annotations=ToolAnnotations(readOnlyHint=False, openWorldHint=True, idempotentHint=False))
async def enqueue_domains(
    domains: Annotated[list[str], Field(description=f"Domínios .br para consultar depois (máx. {MAX_ENQUEUE} por chamada)")],
    batch: Annotated[str | None, Field(description="Id de um lote existente para acrescentar domínios")] = None,
) -> dict[str, Any]:
    """Enfileira domínios .br para consulta em segundo plano, sem estourar o limite do Registro.br.

    Use para listas grandes (ex.: domínios do processo de liberação). Devolve um id de lote;
    acompanhe e leia os resultados com get_batch. Domínios com resposta ainda válida no cache
    são resolvidos sem nova consulta.
    """
    _ensure_worker()
    uniq = list(dict.fromkeys(d for d in domains if d.strip()))
    if len(uniq) > MAX_ENQUEUE:
        return {"error": f"no máximo {MAX_ENQUEUE} domínios por chamada", "received": len(uniq)}
    valid, invalid = [], []
    for d in uniq:
        try:
            valid.append(_normalize(d))
        except ValueError:
            invalid.append(d)
    pending = await asyncio.to_thread(cache.pending_count)
    if pending + len(valid) > QUEUE_MAX:
        return {"error": f"fila cheia ({pending} pendentes, limite {QUEUE_MAX}); tente mais tarde"}
    batch = batch or secrets.token_urlsafe(9)
    added = await asyncio.to_thread(cache.enqueue, batch, valid)
    pending += added
    eta = pending / RATE_PER_SEC if RATE_PER_SEC > 0 else None
    return {
        "batch": batch,
        "queued": added,
        "invalid": invalid,
        "pending_total": pending,
        "eta_minutes": round(eta / 60, 1) if eta is not None else None,
    }


@mcp.tool(annotations=_RO)
async def get_batch(
    batch: Annotated[str, Field(description="Id do lote devolvido por enqueue_domains")],
    only_available: Annotated[bool, Field(description="Listar só os domínios que podem ser registrados")] = True,
    limit: Annotated[int, Field(description="Máximo de resultados devolvidos", ge=1, le=1000)] = 200,
    offset: Annotated[int, Field(description="Pular os primeiros N resultados (paginação)", ge=0)] = 0,
) -> dict[str, Any]:
    """Progresso de um lote enfileirado e uma página dos resultados já consultados.

    'matching' é o total de resultados do filtro; avance 'offset' para ver o resto.
    """
    _ensure_worker()
    b = await asyncio.to_thread(cache.batch, batch, only_available, limit, offset)
    if not (b["pending"] or b["done"] or b["errors"]):
        return {"error": f"lote '{batch}' não encontrado"}
    b["eta_minutes"] = (
        round((b["queued_ahead"] + b["pending"]) / RATE_PER_SEC / 60, 1) if b["pending"] and RATE_PER_SEC > 0 else 0
    )
    b["returned"] = len(b["results"])
    return b


@mcp.custom_route("/healthz", methods=["GET"], include_in_schema=False)
async def healthz(_: Request) -> JSONResponse:
    return JSONResponse({"ok": True})


def _transport_security() -> TransportSecuritySettings:
    hosts = [h.strip() for h in os.getenv("MCP_ALLOWED_HOSTS", "").split(",") if h.strip()]
    if not hosts:
        return TransportSecuritySettings(enable_dns_rebinding_protection=False)
    origins = [o.strip() for o in os.getenv("MCP_ALLOWED_ORIGINS", "").split(",") if o.strip()]
    return TransportSecuritySettings(allowed_hosts=hosts, allowed_origins=origins)


def main() -> None:
    p = argparse.ArgumentParser(description="Servidor MCP isavail-br")
    p.add_argument("--transport", choices=["stdio", "http"], default=os.getenv("MCP_TRANSPORT", "http"))
    p.add_argument("--host", default=os.getenv("HOST", "0.0.0.0"))
    p.add_argument("--port", type=int, default=int(os.getenv("PORT", "8000")))
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    if a.transport == "stdio":
        mcp.run("stdio")
        return
    import uvicorn

    app = mcp.streamable_http_app(
        streamable_http_path="/mcp",
        stateless_http=True,
        json_response=True,
        transport_security=_transport_security(),
        host=a.host,
    )
    server = uvicorn.Server(
        uvicorn.Config(app, host=a.host, port=a.port, proxy_headers=True, forwarded_allow_ips="*")
    )

    async def serve() -> None:
        _ensure_worker()  # retoma a fila pendente logo ao iniciar
        await server.serve()

    asyncio.run(serve())


if __name__ == "__main__":
    main()
