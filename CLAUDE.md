# CLAUDE.md

## Project
**AI Security Event Triage Agent** — a portfolio project. A Python event generator produces
security events (logins, failed logins, suspicious traffic) to Kafka. A Go ingest service
consumes them, validates, dedupes by `event_id`, stores them in PostgreSQL (with pgvector) and
sends triage jobs. A Python LLM agent (tool calling + RAG over MITRE ATT&CK) decides severity,
gives a reason and recommends an action.

## Stack
- **Python** — event generator, LLM agent
- **Go** — ingest service
- **Kafka** — event transport
- **PostgreSQL + pgvector** — event storage and vector search
- **LLM** — a free-tier LLM API (Gemini or Groq — to be decided). Keep the LLM client
  swappable behind a small interface. (Local Ollama ruled out: too slow on the dev machine, an Intel Mac.)
- **LangGraph** — orchestrates the agent as a multi-step workflow (planned)
- **FastAPI** — HTTP endpoint that exposes triage results (planned)
- **docker-compose** — local orchestration
- **Planned:** evals, Prometheus/Grafana, Kubernetes (kind), Helm, GitHub Actions

## Folder structure
| Folder | Purpose |
|---|---|
| `generator/` | Python synthetic security event producer → Kafka |
| `ingest-go/` | Go consumer: validate, dedupe, store in Postgres/pgvector, dispatch triage jobs |
| `agent/` | Python LLM triage agent (LangGraph, tool calling + RAG over MITRE ATT&CK), FastAPI endpoint |
| `deploy/` | docker-compose; later kind, Helm, Prometheus/Grafana |
| `evals/` | Datasets and scripts to evaluate triage quality |
| `docs/` | Architecture notes and design decisions |

## Working rules
1. **Explain before doing** — say what you're about to do and why before doing it.
2. **Small steps** — make small, reviewable changes.
3. **Go: reviewer/tutor mode** — the user writes most of the Go code. Act as a reviewer and
   tutor: explain idioms, point out bugs, suggest improvements. Don't write large chunks of
   Go unless explicitly asked.
4. **Never commit secrets.**
5. **Everything must run for free:** open-source tools locally, and only free-tier APIs.
   API keys live in `.env`, never committed.
6. **Ask before destructive commands** — always ask before running anything that deletes data
   or rewrites history, e.g. `docker compose down -v`, `rm -rf`, `git reset --hard`, dropping
   tables, or force push. Say what will be lost and wait for an explicit yes.

## Local dev environment
- Intel Mac, macOS 13.7, 8 GB RAM.
- Docker runs via **Colima** (qemu VM, 2 CPU, 4 GB RAM), installed with **MacPorts** (no Homebrew).
- **Docker Compose plugin** installed manually in `~/.docker/cli-plugins/`. Use `docker compose`
  (plugin form). There is no standalone `docker-compose` command.
- The whole Docker VM has 4 GB RAM, so keep containers lean: set heap and memory limits.
- **Go 1.27.4** (darwin/amd64), installed with the official pkg into `/usr/local/go`
  (`/usr/local/go/bin` is on PATH via `/etc/paths.d/go`).
- **Python 3.12** (MacPorts, `/opt/local/bin/python3.12`) for the generator; each Python
  service has its own `.venv`.
