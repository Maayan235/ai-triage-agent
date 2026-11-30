# agent

Python LLM triage agent. Uses tool calling and RAG over MITRE ATT&CK to decide an
event's severity, explain the reason and recommend an action.

LLM provider: a free-tier LLM API (Gemini or Groq — to be decided). The LLM client
is kept behind a small interface so the provider can be swapped easily.

_Not implemented yet._
