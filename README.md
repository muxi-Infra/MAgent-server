# MAgent-server

Standalone multi-channel conversational Agent HTTP + SSE server built on Go, Gin, and the [MAgent](../MAgent) SDK.

## Features (M1 MVP)

- Unified REST + SSE API (`/api/v1/*`) defined in [contracts/api-spec.md](contracts/api-spec.md)
- Lazy conversation creation on first `POST /api/v1/chat`
- Streaming SSE events (`run.started`, `reasoning.*`, `text.*`, `tool.*`, `conversation.updated`, `run.completed`, `run.error`, `[DONE]`) with 15s keep-alive heartbeats
- Per-conversation locking, owner isolation, active `run_id` abort support, idle TTL session eviction, and mid-stream `GET /messages` snapshot recovery
- Atomic local JSON metadata store (`data/meta.json`) and JSONL transcript persistence (`data/sessions/<ownerHash>/<convID>.jsonl`)
- OpenAI and OpenAI-compatible endpoints via `OPENAI_API_KEY` / `OPENAI_BASE_URL` / `OPENAI_MODEL`

## Quick Start

1. Copy `.env.example` to `.env` and set your `OPENAI_API_KEY` (and optionally `OPENAI_BASE_URL` / `OPENAI_MODEL`):

   ```bash
   cp .env.example .env
   ```

2. Run the server:

   ```bash
   make run
   ```

3. Verify health:

   ```bash
   curl http://localhost:8080/api/v1/healthz
   ```

## Testing

All tests run deterministically with an in-memory scripted fake `ai.Provider` (no API key or network required):

```bash
make test-race
```
