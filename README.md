# AI Security Event Triage Agent

> **Status: in progress.** This README describes the target architecture and the build plan. The checklist below shows what is done and what is next.

An end-to-end system that ingests security events, enriches them with historical context, and uses an LLM agent to triage them: classify severity, explain the reasoning, and recommend next steps for a SOC analyst.

## Why

Security teams drown in alerts. Most are noise, and the few that matter need context: has this IP shown up before? Did this user do this last week? This project explores how far an LLM agent, grounded in retrieved history and checked by evaluations, can take the first pass of triage.

## Architecture

```
            ┌────────────────────┐
 events ──► │  Ingest service    │  Go · Kafka consumer
            │  validate, enrich  │
            └─────────┬──────────┘
                      │  normalized events
                      ▼
            ┌────────────────────┐      ┌─────────────────────┐
            │   PostgreSQL +     │◄────►│  Anomaly scoring    │  Python · Isolation Forest
            │   pgvector         │      │  (classical ML)     │  tracked with MLflow
            └─────────┬──────────┘      └─────────────────────┘
                      │  similar past events (RAG)
                      ▼
            ┌────────────────────┐
            │  Triage agent      │  Python · LLM (free-tier API)
            │  tools + reasoning │  orchestrated as a multi-step workflow
            └─────────┬──────────┘
                      │  verdict, explanation, next steps
                      ▼
            ┌────────────────────┐
            │  API               │  FastAPI
            └────────────────────┘
```

**Components**

| Component | Tech | Role |
| --- | --- | --- |
| Ingest service | Go, Kafka | Consumes raw security events, validates and normalizes them |
| Storage + retrieval | PostgreSQL, pgvector | Stores events and embeddings; retrieves similar past events as context |
| Anomaly scoring | Python, scikit-learn, MLflow | Classical ML baseline that scores how unusual an event is |
| Triage agent | Python, LLM API | Multi-step agent: retrieves context, calls tools, returns a verdict with reasoning |
| Evaluation | Python | Golden dataset of labeled events; measures accuracy and consistency of verdicts |
| API | FastAPI | Exposes triage results |
| CI | GitHub Actions | Runs tests and the evaluation suite on every change |

## Roadmap

- [x] Repository setup and project skeleton
- [x] Local environment (Docker via Colima)
- [ ] Kafka + PostgreSQL/pgvector with Docker Compose
- [ ] Go ingest service: consume, validate, normalize, store
- [ ] Sample event generator (synthetic security events)
- [ ] Embeddings + similar-event retrieval (RAG)
- [ ] Triage agent: prompt, tool calls, structured verdict
- [ ] Evaluation suite with a labeled golden dataset
- [ ] Anomaly scoring model (Isolation Forest) tracked in MLflow
- [ ] FastAPI endpoint for triage results
- [ ] CI pipeline: tests + evals on every pull request
- [ ] Optional: Spark batch job for historical backfill
- [ ] Optional: small TypeScript dashboard

## Design notes

- **Grounded, not guessing.** The agent only reasons over retrieved events and tool results, and must cite which past events it used.
- **Measured.** A change to the prompt or model is "better" only if the evaluation suite says so.
- **Cheap to run.** Built on a free-tier LLM API and open-source components, runnable on a laptop.

## Built with

Developed with AI-assisted tooling (Claude Code) for scaffolding, review and tests.
