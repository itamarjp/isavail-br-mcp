"""Servidor MCP que consulta a disponibilidade de domínios .br via ISAVAIL."""

from __future__ import annotations

import argparse
import asyncio
import os
import re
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
DB_PATH = os.getenv("ISAVAIL_DB", "isavail-cache.sqlite")
RATE_PER_SEC = float(os.getenv("ISAVAIL_RATE_PER_SEC", "5"))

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
    uvicorn.run(app, host=a.host, port=a.port, proxy_headers=True, forwarded_allow_ips="*")


if __name__ == "__main__":
    main()
