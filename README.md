# AI Security Event Triage Agent

> **Status: in progress.** This README describes the target architecture and the build plan. The checklist below shows what is done and what is next.

An end-to-end system that ingests security events, enriches them with historical context, and uses an LLM agent to triage them: classify severity, explain the reasoning, and recommend next steps for a SOC analyst.

## Why

Security teams drown in alerts. Most are noise, and the few that matter need context: has this IP shown up before? Did this user do this last week? This project explores how far an LLM agent, grounded in retrieved history and checked by evaluations, can take the first pass of triage.

## Architecture

```
 ┌────────────────────┐
 │  Event generator   │  Python · synthetic logins, brute force, impossible travel, ...
 └─────────┬──────────┘
           │  Kafka topic: raw-events
           ▼
 ┌────────────────────┐
 │  Ingest service    │  Go · validate, dedupe by event_id      ──► dlq (invalid events)
 └─────────┬──────────┘
           │  store                        Kafka topic: triage-jobs
           ▼                                          │
 ┌────────────────────┐                               ▼
 │   PostgreSQL +     │◄──── event history ────┌────────────────────┐
 │   pgvector         │◄──── MITRE ATT&CK ─────│  Triage agent      │  Python · LangGraph
 └────────────────────┘      (RAG)             │  tools + reasoning │  LLM (free-tier API)
                                               └─────────┬──────────┘
                                                         │  severity, reason, action
                                                         ▼
                                               ┌────────────────────┐
                                               │  API               │  FastAPI
                                               └────────────────────┘

 Observability: Prometheus + Grafana · Deploy: docker compose → Kubernetes (kind) + Helm
```

**Components**

| Component | Tech | Role |
| --- | --- | --- |
| Event generator | Python, Kafka | Produces synthetic security events, with ground-truth labels kept separately for evals |
| Ingest service | Go, Kafka | Consumes raw events, validates them, dedupes by `event_id`, stores them, sends triage jobs |
| Storage + retrieval | PostgreSQL, pgvector | Stores events and embeddings; retrieves event history and MITRE ATT&CK techniques (RAG) |
| Triage agent | Python, LangGraph, LLM API | Multi-step agent: calls tools, retrieves context, returns severity, reason and recommended action |
| API | FastAPI | Exposes triage results |
| Evaluation | Python | Golden dataset of labeled events; measures accuracy and consistency of verdicts |
| Observability | Prometheus, Grafana | Metrics for throughput, latency and verdicts |
| Deployment | docker compose, kind, Helm | Local dev stack, then Kubernetes |
| CI | GitHub Actions | Runs tests and the evaluation suite on every change |

## Roadmap

- [x] Repository setup and project skeleton
- [x] Local environment (Docker via Colima)
- [x] Kafka + PostgreSQL/pgvector with Docker Compose
- [x] Sample event generator (synthetic security events)
- [ ] Go ingest service: consume, validate, dedupe, store (in progress: validation and schema migrations done; next: event store)
- [ ] RAG: embeddings for event history and MITRE ATT&CK in pgvector
- [ ] Triage agent: prompt, tool calls, structured verdict
- [ ] Agent orchestration with LangGraph
- [ ] FastAPI endpoint for triage results
- [ ] Evaluation suite with a labeled golden dataset
- [ ] Observability: Prometheus + Grafana
- [ ] Kubernetes (kind) + Helm charts
- [ ] CI pipeline: tests + evals on every pull request

## Design notes

- **Grounded, not guessing.** The agent only reasons over retrieved events and tool results, and must cite which past events it used.
- **Measured.** A change to the prompt or model is "better" only if the evaluation suite says so.
- **Cheap to run.** Built on a free-tier LLM API and open-source components, runnable on a laptop.

## Built with

Developed with AI-assisted tooling (Claude Code) for scaffolding, review and tests.
