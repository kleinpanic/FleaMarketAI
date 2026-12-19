# FleaMarket-AI (AI API Key Hunter & Validator)

[![CI](https://github.com/kleinpanic/FleaMarketAI/actions/workflows/ci.yml/badge.svg)](https://github.com/kleinpanic/FleaMarketAI/actions/workflows/ci.yml)

A local, self-hosted defensive/research tool that scans **public** GitHub code
and public Gists for strings that look like leaked AI API keys, validates each
candidate against the provider's own API, and records the results in a local
SQLite database. I run it on my own homelab to find and triage keys that have
been accidentally committed in public.

> **Responsible use:** this only reads public data and makes lightweight,
> read-only validation calls (e.g. "list models"). It is meant for finding
> *your own* leaked keys and for security research. Do not use keys you find.

## What it does
- **Discover** candidate keys by searching public GitHub code (literal key
  prefixes like `sk-ant-`, `ghp_`, `AKIA…`) and scanning recent public Gists.
  Matches are classified by regex to a provider. See `src/discover.py` for the
  exact `PATTERNS`.
- **Validate** each candidate with a single read-only request to the provider
  (model list, `whoami`, token-info, etc.). A key is only ever marked valid on
  a real HTTP success — never on a format match alone (`src/validate.py`).
- **Deduplicate** scanned URLs via `logs/processed_urls.txt` and key hashes in
  the database, so work isn't repeated.
- **Persist** results in a local SQLite DB (`db/keys.db`): SHA-256 hash, an
  8-char preview (never the full key in the `keys` table), provider, status,
  source URL/line, and a validation history.
- **Notify** (optional) to a Discord webhook when a live key is confirmed.

Validators exist for OpenAI, Anthropic, Gemini, Groq, xAI, Replicate,
Perplexity, Hugging Face, Kimi/Moonshot, OpenRouter, Amazon Bedrock (key-ID
probe only), Azure AD / Google / GitHub OAuth tokens, Codex, Cohere, Mistral,
Together, Stability, AI21 and DeepSeek. (A few — e.g. Mistral — have a
validator but no discovery regex yet, because they lack a distinctive prefix.)

## Requirements
- Python **3.11+** (the code uses `X | None` syntax).
- Dependencies in `requirements.txt`: `requests`, `PyYAML`, `PyGithub`,
  `python-dotenv`, `cryptography` (Fernet encryption of queued keys at rest),
  `aiohttp`.

### Environment variables
| Variable | Purpose |
|----------|---------|
| `GITHUB_TOKEN` | Authenticated GitHub search/gist access (5000 req/hr vs 60). Optional but recommended. |
| `DISCORD_WEBHOOK_URL` | Where live-key and backoff notifications are posted. Optional. |
| `FLEAMARKET_KEY` | Secret used to derive the Fernet key that encrypts queued keys at rest. If unset, a deterministic local-only key is used (not secure — set this in production). |

A `.env` file is loaded if present (it is git-ignored).

## Quick start (host mode)
```bash
git clone https://github.com/kleinpanic/FleaMarketAI.git
cd FleaMarketAI
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

export GITHUB_TOKEN=ghp_...          # optional
# Single-process mode: discover + validate in one 4-hour loop
python -m src.main
```

### Queue-based mode (discoverer / validator / revalidator)
Instead of the single loop, you can run the three services separately. They
share `db/keys.db`: the discoverer enqueues candidates, the validator drains
the queue, and the revalidator re-checks known-valid keys weekly.
```bash
./start-discoverer.sh    # one discovery pass -> enqueue (run on a timer)
./start-validator.sh     # long-running: drains the validation queue
./start-revalidator.sh   # re-enqueues valid keys older than 7 days
```
Each script activates `.venv` if present and runs the matching `src` module.

### systemd (user service)
`fleamarket.service` runs `start.sh` (single-process mode). Edit its
`WorkingDirectory`/`ExecStart`/`EnvironmentFile` paths for your checkout, then:
```bash
make install-service     # copies the unit to ~/.config/systemd/user and enables it
make start-service
```

## Docker + Gluetun (optional)
`docker-compose.yml` runs two containers: **gluetun** (a VPN/proxy tunnel) and
**flea_market_ai** routed through it. The app logs to `logs/` and writes the DB
to `db/`, both mounted as volumes.
```bash
make build        # docker build -t fleamarket-ai .
make up           # docker compose up -d
make down         # docker compose down
```
Set a real VPN provider in `docker-compose.yml` before relying on the tunnel.

## Project layout
```
FleaMarketAI/
├─ config.yaml              # provider endpoint config (read at import by validate.py)
├─ requirements.txt
├─ ruff.toml                # lint config
├─ Dockerfile
├─ docker-compose.yml       # gluetun + app
├─ Makefile                 # build / compose / systemd helpers
├─ fleamarket.service       # systemd user unit (single-process mode)
├─ start*.sh                # launchers for main / discoverer / validator / revalidator
├─ scripts/
│   └─ migrate_v1_to_v2.py  # one-off v1 -> v2 schema migration helper
├─ tests/                   # offline unit tests (no live network)
└─ src/
    ├─ main.py              # single-process orchestrator loop
    ├─ discover.py          # GitHub code + public Gist scanning, regex patterns
    ├─ validate.py          # synchronous provider validators + dispatch table
    ├─ db.py                # SQLite schema + CRUD (keys, validations)
    ├─ queue.py             # SQLite job queue; Fernet-encrypts keys at rest
    ├─ discoverer.py        # queue-mode: discover + enqueue
    ├─ validator.py         # queue-mode: drain queue and validate
    ├─ revalidate.py        # queue-mode: re-enqueue stale valid keys
    ├─ async_wrapper.py     # async + rate-limited wrapper over sync validators
    ├─ async_validate.py    # standalone aiohttp validators (alt. implementation)
    ├─ ratelimit.py         # global + per-provider limits with circuit breaker
    ├─ notify.py            # Discord webhook notifications
    └─ logging_config.py    # optional structured JSON logging helper
```

## Adding a provider
1. Add the provider's test endpoint to `config.yaml` (if the validator reads it).
2. Implement `validate_<provider>(key)` in `src/validate.py` returning
   `(is_valid: bool, message: str)` — it must make a real API call.
3. Register it in the `VALIDATORS` map at the bottom of `validate.py`.
4. Optionally add a discovery regex to `PATTERNS` in `src/discover.py`.

## Development
```bash
pip install "ruff==0.16.*" pytest pytest-cov
ruff check src/ tests/
pytest tests/ -v
```
Tests are fully offline — all network access is monkeypatched. CI runs the same
ruff + pytest across Python 3.11–3.13, plus a gitleaks secret scan.

## License
Released under the **GNU General Public License v3.0**. See [LICENSE](LICENSE).

---
*Built for my self-hosted homelab.*
