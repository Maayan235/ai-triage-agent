# CLAUDE.md

## Project
**AI Security Event Triage Agent** — a portfolio project. A Python event generator produces
security events (logins, failed logins, suspicious traffic) to Kafka. A Go ingest service
consumes them, validates, dedupes by `event_id`, stores them in PostgreSQL (with pgvector) and
sends triage jobs. A Go classify worker sends each job to a severity classifier service (a
cheap model: a keyword-rule stub first, a fine-tuned DistilBERT later) and escalates only
serious or uncertain events to a Python LLM agent (tool calling + RAG over MITRE ATT&CK), which
decides severity, gives a reason and recommends an action.

Production readiness (serving a model, resilience, monitoring, evaluation) is a main goal, so
those parts (classifier service, classify worker, metrics, eval harness) come before the LLM
agent in the roadmap.

## Stack
- **Python** — event generator, classifier service, LLM agent, evals
- **Go** — ingest service, classify worker
- **Kafka** — event transport
- **PostgreSQL + pgvector** — event storage and vector search
- **LLM** — a free-tier LLM API (Gemini or Groq — to be decided). Keep the LLM client
  swappable behind a small interface. (Local Ollama ruled out: too slow on the dev machine, an Intel Mac.)
- **LangGraph** — orchestrates the agent as a multi-step workflow (planned)
- **FastAPI** — classifier service (`POST /classify`) and the triage results endpoint (planned)
- **PyTorch + ONNX** — fine-tune DistilBERT on **Google Colab** (the dev Mac is Intel with
  little disk space: no local training), export to ONNX, serve with onnxruntime (planned)
- **Prometheus + Grafana** — metrics, a dashboard and an alert rule (planned)
- **docker-compose** — local orchestration
- **Planned:** Kubernetes (kind), Helm, GitHub Actions

## Folder structure
| Folder | Purpose |
|---|---|
| `generator/` | Python synthetic security event producer → Kafka |
| `ingest-go/` | Go module: `cmd/ingest` (validate, dedupe, store, dispatch triage jobs) and, planned, `cmd/classify` (the classify worker) |
| `classifier/` | Python FastAPI severity classifier service: stub rules first, ONNX DistilBERT later (planned) |
| `agent/` | Python LLM triage agent (LangGraph, tool calling + RAG over MITRE ATT&CK), FastAPI endpoint |
| `deploy/` | docker-compose; later kind, Helm, Prometheus/Grafana |
| `evals/` | Eval harnesses: `evals/classifier/` and `evals/agent/`, sharing label loading and metrics |
| `docs/` | Architecture notes and design decisions |

## Design decisions
Decided with the user; keep them unless the user changes them, and keep the reasons: they
matter as much as the choices.

**Pipeline**
- **Cascade, not "the agent calls the classifier as a tool".** `raw-events` → ingest →
  `triage-jobs` → classify worker → `POST /classify` → stores the verdict → escalates to
  `agent-jobs` only if severity ≥ `medium` or confidence is below a threshold → LLM agent.
  The cheap model handles the bulk; the LLM (free-tier quota) gets only the hard cases. The
  resilience, metrics and model versioning live in the worker, not inside the agent.
- **Why the LLM is still needed:** per-event features can't separate brute force from
  password typos, or impossible travel from a VPN login. That needs user history (the
  agent's RAG). The classifier eval is expected to show this weakness.
- **Triage job format stays thin:** value `{"event_id": "..."}`, header `schema_version: 1`,
  key = user. Consumers read the full row from Postgres.

**Delivery guarantees (at-least-once everywhere)**
- Offsets are committed only after a record is fully handled; a bad message goes to a DLQ
  and is committed, never stops the consumer (no poison pill).
- Ingest: insert (`ON CONFLICT DO NOTHING`) → status `enqueued`? skip → send job → mark
  enqueued. **Send before mark**: a crash gives a duplicate job, never a lost one. The one
  duplicate-job window (crash after the job's ack, before the mark) is accepted; consumers of
  jobs **must dedupe on `event_id`**. The mark runs with its own short context so Ctrl-C
  right after the send doesn't widen the window.
- Classify worker results: table keyed by `(event_id, model_version)`, `ON CONFLICT DO
  NOTHING`. Idempotent on redelivery, and lets the stub and DistilBERT verdicts sit side by
  side for comparison. Requests carry `Idempotency-Key: <event_id>`.

**Failures and retries**
- `withRetry` lives in `internal/retry`: the caller passes `retryable func(error) bool`
  (Postgres: transient error classes; classifier: timeouts and 5xx only), exponential
  backoff with **full jitter**, and a total time budget that stays under Kafka's 60 s
  rebalance timeout (rebalances are blocked while a batch is being handled).
- Postgres transient errors: retry, then exit without committing (restart resumes there).
  Permanent errors (classes 22, 23): DLQ with stage `store`. Job send failure: exit, row
  stays `pending`, redelivery resends the job.
- **Two DLQs, two meanings:** `dlq` = bad data (needs a fix before replay); `classify-dlq` =
  valid event whose dependency failed (replay with a redrive script once it's healthy).
- **Circuit breaker vs DLQ:** per-request failures go to `classify-dlq` after the last
  attempt, but after N consecutive failures the worker pauses consumption and probes the
  service instead of draining the whole topic into the DLQ during an outage.

**Evaluation**
- Eval data comes from generator labels (`expected_severity`), using **seeds kept separate**
  from any training data.
- Report **macro-F1** (plus per-class precision/recall/F1 and a confusion matrix): `info`
  dominates, so accuracy alone flatters the model. Also p50/p95 latency. `--compare` fails
  if a new `model_version` is worse; it runs in CI.
- **Synthetic-data caveat:** events come from templates, so a fine-tuned model can learn the
  templates and score near 100%. Say so openly rather than presenting the score as real-world.

**Code structure**
- The consumer loop (poll, process batch, commit, `AllowRebalance`) moves to
  `internal/consumer` with a `Handler` interface as the **first commit of the classify
  stage** (not in ingest step 6), so `cmd/classify` reuses the loop the kfake test covers.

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
