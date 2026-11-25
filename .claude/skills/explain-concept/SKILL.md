---
name: explain-concept
description: Teaching mode for Mini-Shop - explain a microservice/Kafka concept or a piece of project code in Vietnamese, tied to this project's actual code and docs, with a hands-on experiment. Use when the user asks "tại sao", "là gì", "giải thích", "why", or wants to understand a pattern (outbox, saga, idempotency, partition, consumer group, DLT...).
---

# Explain a concept (teaching mode)

The user is learning microservices + Kafka. Answer in Vietnamese, keep English technical terms.

## Structure every explanation as
1. **Một câu tóm tắt** — the idea in one sentence.
2. **Vấn đề** — what breaks without it, using a Mini-Shop scenario (order/inventory/notification).
3. **Giải pháp** — how it works; a small ASCII or mermaid diagram if helpful.
4. **Trong dự án** — point to the real file/line (`order-service/.../OutboxPublisher.java:42`) or to `docs/03-patterns.md` section if not implemented yet.
5. **Thí nghiệm** — a concrete experiment the user can run (kill a service, send a duplicate, reset offsets) with expected result.
6. **Key note** — one 🔑 line to remember; link to `docs/07-key-notes.md` if it is there.

## Rules
- Prefer the project's real code over generic examples; read the code before explaining it.
- Don't dump theory beyond what the current roadmap phase needs (check `docs/00-roadmap.md`).
- If the user's understanding has a misconception, say so directly and correct it.
- End with one self-check question for the user.
