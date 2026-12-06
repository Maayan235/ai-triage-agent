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
 │  Ingest service    │  Go · validate, dedupe by event_id, store ──► dlq (invalid events)
 └─────────┬──────────┘
           │  Kafka topic: triage-jobs
           ▼
 ┌────────────────────┐  POST /classify  ┌────────────────────┐
 │  Classify worker   │ ───────────────► │  Classifier        │  FastAPI · keyword stub,
 │  Go · retries,     │                  │  service           │  later DistilBERT (ONNX)
 │  circuit breaker   │ ──► classify-dlq └────────────────────┘
 └─────────┬──────────┘
           │  escalate: severity ≥ medium or low confidence
           │  Kafka topic: agent-jobs
           ▼
 ┌────────────────────┐
 │  Triage agent      │  Python · LangGraph, tools + reasoning, LLM (free-tier API)
 └─────────┬──────────┘
           │  severity, reason, action
           ▼
 ┌────────────────────┐
 │  API               │  FastAPI
 └────────────────────┘

 PostgreSQL + pgvector: events, classifier verdicts, event history and MITRE ATT&CK (RAG)
 Observability: Prometheus + Grafana · Deploy: docker compose → Kubernetes (kind) + Helm
```

**Components**

| Component | Tech | Role |
| --- | --- | --- |
| Event generator | Python, Kafka | Produces synthetic security events, with ground-truth labels kept separately for evals |
| Ingest service | Go, Kafka | Consumes raw events, validates them, dedupes by `event_id`, stores them, sends triage jobs |
| Classify worker | Go, Kafka | Sends each triage job to the classifier with timeouts, retries and a circuit breaker; stores the verdict; escalates serious or uncertain events to the agent |
| Classifier service | Python, FastAPI | `POST /classify` returns severity, confidence and model version. A keyword-rule stub first, then DistilBERT fine-tuned with PyTorch and served with ONNX Runtime |
| Storage + retrieval | PostgreSQL, pgvector | Stores events, verdicts and embeddings; retrieves event history and MITRE ATT&CK techniques (RAG) |
| Triage agent | Python, LangGraph, LLM API | Multi-step agent for escalated events: calls tools, retrieves context, returns severity, reason and recommended action |
| API | FastAPI | Exposes triage results |
| Evaluation | Python | Labeled events from the generator; classifier metrics (macro-F1, per-class precision/recall, confusion matrix, latency) with a model comparison mode, and agent evals |
| Observability | Prometheus, Grafana | Metrics for throughput, latency and verdicts |
| Deployment | docker compose, kind, Helm | Local dev stack, then Kubernetes |
| CI | GitHub Actions | Runs tests and the evaluation suite on every change |

## Roadmap

- [x] Repository setup and project skeleton
- [x] Local environment (Docker via Colima)
- [x] Kafka + PostgreSQL/pgvector with Docker Compose
- [x] Sample event generator (synthetic security events)
- [ ] Go ingest service: consume, validate, dedupe, store, send triage jobs (in progress: validation, the dead-letter queue and the event store package are done; next: wiring the store into the consumer and sending triage jobs)
- [ ] CI pipeline: Go and Python tests on every pull request
- [ ] Severity classifier service: FastAPI stub with keyword rules, configurable latency and failure rate
- [ ] Classify worker: retries with backoff and jitter, timeouts, circuit breaker, `classify-dlq`, idempotent verdicts
- [ ] Observability: Prometheus metrics, Grafana dashboard, alert rule
- [ ] Classifier evaluation harness: macro-F1, per-class precision/recall, confusion matrix, latency, model comparison in CI
- [ ] RAG: embeddings for event history and MITRE ATT&CK in pgvector
- [ ] Triage agent for escalated events: prompt, tool calls, structured verdict
- [ ] Agent orchestration with LangGraph
- [ ] FastAPI endpoint for triage results
- [ ] Agent evaluation suite with the labeled golden dataset
- [ ] DistilBERT classifier: fine-tuned on Colab, exported to ONNX, compared to the stub
- [ ] Kubernetes (kind) + Helm charts

## Design notes

- **Grounded, not guessing.** The agent only reasons over retrieved events and tool results, and must cite which past events it used.
- **Cheap model first.** A small classifier handles every event; only serious or uncertain ones reach the LLM.
- **Measured.** A change to the prompt or model is "better" only if the evaluation suite says so.
- **Cheap to run.** Built on a free-tier LLM API and open-source components, runnable on a laptop.

## Built with

Developed with AI-assisted tooling (Claude Code) for scaffolding, review and tests.
