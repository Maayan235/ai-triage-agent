# AI Security Event Triage Agent

A pipeline that triages security events with an LLM agent. A Python generator publishes
synthetic security events (logins, failed logins, suspicious traffic) to Kafka; a Go ingest
service validates, dedupes and stores them in PostgreSQL with pgvector; a Python agent backed
by a free-tier LLM API (Gemini or Groq — to be decided) uses tool calling and RAG over
MITRE ATT&CK to assign severity, explain why, and recommend an action. Runs entirely for free.

**Status: work in progress**
