# isavail-br-mcp

Servidor [MCP](https://modelcontextprotocol.io) que consulta em tempo real a
disponibilidade de domínios **.br** no Registro.br, usando o protocolo
[ISAVAIL](https://ftp.registro.br/pub/isavail/) (UDP porta 43).

Com ele o Claude (ou qualquer cliente MCP) responde perguntas como
"o domínio minhaempresa.com.br está livre?" ou "quais destas 10 variações
de nome estão disponíveis?".

## Tools

| Tool | O que faz |
|---|---|
| `check_domain_br(domain, suggest=true, refresh=false)` | Consulta um domínio. Aceita também URL (`https://www.x.com.br/`). |
| `check_domains_br(domains, suggest=false, refresh=false)` | Consulta até 20 domínios e devolve a lista dos disponíveis. |
| `enqueue_domains(domains, batch=null)` | Enfileira até 1000 domínios por chamada para consulta em segundo plano; devolve o id do lote. |
| `get_batch(batch, only_available=true, limit=200, offset=0)` | Progresso do lote (pendentes, feitos, erros, previsão) e os resultados já consultados. |

As tools de consulta são somente leitura. A resposta traz `status`, `status_text`, `available`
e, conforme o caso, `expiration_date`, `nameservers`, `tickets`, datas do
processo de liberação e `suggestions`.

| status | significado | `available` |
|---|---|---|
| 0 | disponível | ✓ |
| 1 | disponível com tickets concorrentes | ✓ |
| 2 | registrado | |
| 3 | indisponível (reservado etc.) | |
| 4 | consulta inválida | |
| 5 | aguardando processo de liberação | |
| 6 | disponível, processo de liberação em andamento | ✓ |
| 7 | idem, com tickets concorrentes | ✓ |
| 8 | erro (ex.: limite de consultas) | |
| 9 | processo de liberação competitivo | |

## Rodando

```bash
pip install .
isavail-br-mcp                     # HTTP em 0.0.0.0:8000, endpoint /mcp
isavail-br-mcp --transport stdio   # para uso local (Claude Desktop, Claude Code)
```

Container:

```bash
podman run --rm -p 8000:8000 ghcr.io/itamarjp/isavail-br-mcp:latest
```

Endpoint MCP: `http://HOST:8000/mcp` · health check: `GET /healthz`

> O servidor precisa de saída **UDP para avail.registro.br:43**.

### Variáveis de ambiente

| Variável | Padrão | Descrição |
|---|---|---|
| `PORT` / `HOST` | `8000` / `0.0.0.0` | Onde escutar |
| `ISAVAIL_LANG` | `PT` | Idioma das mensagens do Registro.br (`PT` ou `EN`) |
| `ISAVAIL_RATE_PER_SEC` | `1` | Máximo de consultas por segundo ao Registro.br (todas as sessões somadas). Acima disso o Registro.br responde "taxa máxima de consultas excedida" em consultas em lote |
| `ISAVAIL_DB` | `isavail-cache.sqlite` (`/data/...` no container) | Arquivo SQLite do cache |
| `ISAVAIL_AVAILABLE_TTL_DAYS` | `60` | Dias de cache para domínio disponível (status 0, não existe) |
| `ISAVAIL_CACHE_TTL` | `300` | Segundos de cache para os demais status sem data (1, 3, 4, 5) |
| `ISAVAIL_MAX_BATCH` | `20` | Máximo de domínios por chamada de `check_domains_br` |
| `ISAVAIL_MAX_ENQUEUE` | `1000` | Máximo de domínios por chamada de `enqueue_domains` |
| `ISAVAIL_QUEUE_MAX` | `200000` | Máximo de itens pendentes na fila (todos os lotes) |
| `ISAVAIL_BACKOFF_MIN` / `ISAVAIL_BACKOFF_MAX` | `60` / `900` | Pausa da fila (s) após "taxa excedida" |
| `ISAVAIL_TIMEOUT` | `3` | Timeout por tentativa UDP (3 tentativas) |
| `ISAVAIL_COOKIE_FILE` | — | Arquivo para persistir o cookie (opcional; por padrão fica em memória) |
| `MCP_ALLOWED_HOSTS` | — | Ex.: `isavail.seudominio.com.br`. Ativa a proteção contra DNS rebinding |

## Fila de consultas

Para listas grandes, `enqueue_domains` grava os domínios na tabela `queue` do
mesmo SQLite e um worker em segundo plano consulta um por vez, no ritmo de
`ISAVAIL_RATE_PER_SEC` (o mesmo limitador das consultas diretas). Quando o
Registro.br responde "taxa máxima de consultas excedida" (status 8), o item
continua pendente e a fila pausa (60 s, dobrando até 15 min). A fila sobrevive
a reinícios do pod e é retomada ao subir. Domínios com resposta válida no cache
não são consultados de novo.

```sql
CREATE TABLE queue (
    id          INTEGER PRIMARY KEY,
    batch       TEXT    NOT NULL,             -- id do lote
    fqdn        TEXT    NOT NULL,
    state       TEXT    NOT NULL DEFAULT 'pending',  -- pending | done | error
    attempts    INTEGER NOT NULL DEFAULT 0,
    enqueued_at REAL    NOT NULL,
    done_at     REAL,
    error       TEXT,
    UNIQUE (batch, fqdn)
);
```

Os resultados de cada lote vêm da tabela `domains` (o cache). O id do lote é
aleatório: só quem enfileirou sabe qual é.

## Cache (SQLite)

Cada domínio consultado vira uma linha na tabela `domains` (upsert):

```sql
CREATE TABLE domains (
    fqdn        TEXT PRIMARY KEY,
    status      INTEGER NOT NULL,
    result      TEXT    NOT NULL,   -- JSON da última resposta
    queried_at  REAL    NOT NULL,   -- epoch da última consulta ao Registro.br
    expires_at  REAL    NOT NULL,   -- epoch em que o cache deixa de valer
    first_seen  REAL    NOT NULL,
    query_count INTEGER NOT NULL DEFAULT 1,
    expiration_date TEXT,           -- 'YYYY-MM-DD' (status 2; NULL se isento ou não registrado)
    nameservers     TEXT            -- 'ns1.x.br,ns2.x.br' (status 2)
);
CREATE INDEX domains_expires ON domains(expires_at);
CREATE INDEX domains_expiration_date ON domains(expiration_date);
```

Bancos criados por versões anteriores ganham as colunas novas automaticamente.

| Resposta | Cache vale até |
|---|---|
| 2 registrado | 00:00 (horário de Brasília) da data de expiração do domínio |
| 2 registrado, isento de pagamento | 365 dias |
| 6/7/9 processo de liberação | fim do processo |
| 0 disponível (não existe) | `ISAVAIL_AVAILABLE_TTL_DAYS` (60 dias) |
| 1, 3, 4, 5 | `ISAVAIL_CACHE_TTL` |
| 8 erro | não é guardado |

Respostas do cache trazem `cached: true`, `cached_at` e `cache_expires_at`.
`refresh=true` força nova consulta (útil se um domínio registrado trocou de DNS
ou se um domínio que constava como disponível foi registrado nesse meio tempo).

Ver a fila:

```bash
sqlite3 -header -column /data/isavail-cache.sqlite \
  "SELECT batch, state, count(*) FROM queue GROUP BY batch, state"
```

Consultar o histórico:

```bash
sqlite3 /data/isavail-cache.sqlite \
  "SELECT fqdn, status, datetime(queried_at,'unixepoch','-3 hours'), query_count FROM domains ORDER BY queried_at DESC LIMIT 20"

# domínios consultados que vencem nos próximos 30 dias
sqlite3 /data/isavail-cache.sqlite \
  "SELECT fqdn, expiration_date FROM domains WHERE expiration_date BETWEEN date('now') AND date('now','+30 days') ORDER BY expiration_date"

# domínios que usam um nameserver
sqlite3 /data/isavail-cache.sqlite \
  "SELECT fqdn FROM domains WHERE ','||nameservers||',' LIKE '%,ns1.ispbrasil.com.br,%'"
```

## Usando no Claude

1. Publique o servidor com HTTPS (veja `deploy/k8s.yaml`).
2. No Claude: **Configurações → Conectores → Adicionar conector personalizado**,
   URL `https://isavail.seudominio.com.br/mcp`.

Claude Code:

```bash
claude mcp add --transport http isavail-br https://isavail.seudominio.com.br/mcp
```

## Uso público

O servidor não tem autenticação: os dados são públicos e as tools só leem.
Para não abusar do serviço do Registro.br (que limita a taxa por IP de origem),
ele tem cache, limite de lote e um limitador global de taxa (1 consulta/s por padrão). Se for expor na
internet, vale também colocar rate limit por IP na frente (Cloudflare ou
Traefik middleware).

## Testes

```bash
pip install -e ".[test]"
pytest
```

Os testes usam um servidor ISAVAIL falso em UDP local, sem tocar no Registro.br.

## Créditos

Protocolo e clientes de referência: Registro.br / NIC.br
(<https://ftp.registro.br/pub/isavail/>, licença BSD). Este projeto é uma
reimplementação em Python a partir da especificação `Protocolo-ISAVAIL.txt`.
