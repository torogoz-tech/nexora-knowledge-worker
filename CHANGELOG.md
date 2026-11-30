# Changelog

## 0.4.1

- Upgrade shared job-store dependencies to the immutable 0.4.1 release.

## 0.4.0

- Extract knowledge synthesis, RAG processing, daily developer analysis, and rating refresh into an independently scalable worker.
- Use RabbitMQ as a wake-up signal and PostgreSQL claims as the source of truth, with startup and reconnect recovery.
- Process AI task reviews and private contributor ratings with fenced claims, durable bounded retries, and release-worker transition wake-ups.
- Move worker persistence and database connection handling to the shared knowledge store packages, excluding unrelated API persistence and code-indexing dependencies.
- Keep the worker's bounded OpenAI client and synthesis prompts inside this service so its build does not depend on API source history.
