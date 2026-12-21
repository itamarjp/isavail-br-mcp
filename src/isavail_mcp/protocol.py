"""Cliente do protocolo ISAVAIL (disponibilidade de domínios .br do Registro.br).

Reimplementação baseada na especificação Protocolo-ISAVAIL.txt distribuída em
https://ftp.registro.br/pub/isavail/ . Transporte UDP porta 43, codificação
ISO-8859-1, uma pergunta e uma resposta por pacote.
"""

from __future__ import annotations

import os
import secrets
import socket
import threading
import time
from dataclasses import asdict, dataclass, field

DEFAULT_SERVER = "avail.registro.br"
DEFAULT_PORT = 43
PROTOCOL_VERSION = 2
MAX_UDP_SIZE = 512
INVALID_COOKIE = "0" * 20

STATUS_TEXT = {
    0: ("available", "disponível"),
    1: ("available with competing tickets", "disponível com tickets concorrentes"),
    2: ("registered", "registrado"),
    3: ("unavailable", "indisponível"),
    4: ("invalid query", "consulta inválida"),
    5: ("waiting release process", "aguardando processo de liberação"),
    6: ("available, release process in progress", "disponível no processo de liberação em andamento"),
    7: (
        "available, release process in progress with competing tickets",
        "disponível no processo de liberação em andamento com tickets concorrentes",
    ),
    8: ("error", "erro"),
    9: ("competitive release process in progress", "domínio em processo de liberação competitivo"),
}

# Status em que o domínio pode ser pedido agora (eventualmente concorrendo com outros tickets)
REGISTRABLE = {0, 1, 6, 7}


class IsAvailError(Exception):
    """Falha de rede ou resposta que não pôde ser interpretada."""


@dataclass
class AvailResult:
    fqdn: str
    status: int
    status_text: str
    available: bool
    fqdn_ace: str | None = None
    message: str | None = None
    expiration_date: str | None = None
    publication_status: str | None = None
    nameservers: list[str] = field(default_factory=list)
    tickets: list[int] = field(default_factory=list)
    release_start: str | None = None
    release_end: str | None = None
    accepting_tickets_until: str | None = None
    suggestions: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {k: v for k, v in asdict(self).items() if v not in (None, [], "")}


@dataclass
class _Raw:
    kind: str  # "CK" ou "ST"
    qid: str | None
    cookie: str | None = None
    status: int | None = None
    lines: list[str] = field(default_factory=list)


def _split_ints(line: str) -> list[int]:
    out = []
    for t in line.split("|"):
        t = t.strip()
        if t.isdigit():
            out.append(int(t))
    return out


def _suggestions(line: str | None) -> list[str]:
    if not line:
        return []
    return [f"{s}.br" for s in line.split("|") if s.strip()]


def parse_packet(data: bytes) -> _Raw:
    """Separa o pacote em cabeçalho (CK/ST) e linhas extras."""
    text = data.decode("iso-8859-1")
    lines = [ln.strip() for ln in text.replace("\r\n", "\n").split("\n")]
    lines = [ln for ln in lines if ln and not ln.startswith("%")]
    if not lines:
        raise IsAvailError("resposta vazia")
    head = lines[0].split()
    if head[0] == "CK" and len(head) >= 3:
        return _Raw(kind="CK", cookie=head[1][:20], qid=head[2])
    if head[0] == "ST" and len(head) >= 2:
        try:
            status = int(head[1])
        except ValueError as e:
            raise IsAvailError(f"status inválido: {lines[0]!r}") from e
        qid = head[2] if len(head) >= 3 else None
        return _Raw(kind="ST", qid=qid, status=status, lines=lines[1:])
    raise IsAvailError(f"cabeçalho desconhecido: {lines[0]!r}")


def build_result(raw: _Raw, queried: str, lang: int = 1) -> AvailResult:
    """Interpreta as linhas extras de uma resposta ST conforme o status."""
    st = raw.status
    assert st is not None
    lines = raw.lines
    text = STATUS_TEXT.get(st, ("unknown", "desconhecido"))[1 if lang == 1 else 0]

    def line(i: int) -> str | None:
        return lines[i] if len(lines) > i else None

    if st == 8:
        return AvailResult(fqdn=queried, status=st, status_text=text, available=False,
                           message=" ".join(lines) or None)

    names = (line(0) or queried).split("|")
    r = AvailResult(fqdn=names[0], status=st, status_text=text, available=st in REGISTRABLE)
    if len(names) == 2:
        # "fqdn-ace|fqdn" para domínios com acentos
        r.fqdn_ace, r.fqdn = names[0], names[1]

    if st == 1:
        r.tickets = _split_ints(line(1) or "")
    elif st == 2:
        parts = (line(1) or "").split("|")
        if parts and parts[0]:
            r.expiration_date = "isento de pagamento" if parts[0] == "0" else parts[0]
        if len(parts) > 1:
            r.publication_status = parts[1]
        r.nameservers = [p for p in parts[2:] if p]
        r.suggestions = _suggestions(line(2))
    elif st == 3:
        r.message = line(1)
        r.suggestions = _suggestions(line(2))
    elif st == 4:
        r.message = line(1)
    elif st in (6, 7):
        dates = (line(1) or "").split("|")
        if len(dates) >= 2:
            r.release_start, r.release_end = dates[0], dates[1]
        if st == 7:
            r.tickets = _split_ints(line(2) or "")
    elif st == 9:
        dates = (line(1) or "").split("|")
        if len(dates) >= 3:
            r.release_start, r.release_end, r.accepting_tickets_until = dates[:3]
        r.tickets = _split_ints(line(2) or "")
    return r


class AvailClient:
    """Cliente UDP thread-safe. Guarda o cookie em memória (e opcionalmente em arquivo)."""

    def __init__(
        self,
        server: str = DEFAULT_SERVER,
        port: int = DEFAULT_PORT,
        lang: int = 1,
        timeout: float = 3.0,
        retries: int = 3,
        cookie_file: str | None = None,
    ) -> None:
        self.server = server
        self.port = port
        self.lang = lang
        self.timeout = timeout
        self.retries = retries
        self.cookie_file = cookie_file
        self._lock = threading.Lock()
        self._cookie = self._load_cookie()

    def _load_cookie(self) -> str:
        if self.cookie_file and os.path.exists(self.cookie_file):
            try:
                with open(self.cookie_file) as f:
                    c = f.read().strip()
                if len(c) == 20:
                    return c
            except OSError:
                pass
        return INVALID_COOKIE

    def _save_cookie(self, cookie: str) -> None:
        self._cookie = cookie
        if self.cookie_file:
            try:
                with open(self.cookie_file, "w") as f:
                    f.write(cookie)
            except OSError:
                pass

    def _exchange(self, fqdn: str, suggest: bool) -> _Raw:
        qid = str(secrets.randbelow(10**10))
        query = f"{PROTOCOL_VERSION} {self._cookie} {self.lang} {qid} {fqdn} {1 if suggest else 0}"
        family = socket.AF_INET6 if ":" in self.server else 0
        infos = socket.getaddrinfo(self.server, self.port, family, socket.SOCK_DGRAM)
        af, _, _, _, addr = infos[0]
        with socket.socket(af, socket.SOCK_DGRAM) as sock:
            for attempt in range(1, self.retries + 1):
                sock.sendto(query.encode("iso-8859-1"), addr)
                deadline = time.monotonic() + self.timeout * attempt
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    sock.settimeout(remaining)
                    try:
                        data = sock.recv(MAX_UDP_SIZE)
                    except socket.timeout:
                        break
                    raw = parse_packet(data)
                    # status 8 pode vir sem qid; demais devem casar com o nosso
                    if raw.qid == qid or (raw.kind == "ST" and raw.status == 8):
                        return raw
        raise IsAvailError(f"sem resposta de {self.server}:{self.port} após {self.retries} tentativas")

    def query(self, fqdn: str, suggest: bool = True) -> AvailResult:
        fqdn = fqdn.strip().rstrip(".").lower()
        with self._lock:
            raw = self._exchange(fqdn, suggest)
            if raw.kind == "CK":
                # cookie inválido/expirado: guarda o novo e repete uma vez
                self._save_cookie(raw.cookie or INVALID_COOKIE)
                raw = self._exchange(fqdn, suggest)
                if raw.kind == "CK":
                    raise IsAvailError("servidor continuou recusando o cookie")
        return build_result(raw, fqdn, self.lang)
