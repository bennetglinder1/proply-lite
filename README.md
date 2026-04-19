# proply-lite

A minimal reference implementation of the Proply GTM memory pattern — identity resolution, signal ingestion, pipeline stage compute, and a memory API for agents. Runs on SQLite. ~500 lines of Python.

**This is educational.** It shows how the pattern works, not how to run it in production. You will hit the SQLite wall in about two weeks. That's the point — the hosted [Proply](https://goproply.com) service is what you graduate to.

For the full architecture spec: [proply/research](https://github.com/bennetglinder1/proply-go-to-market-crm)

---

## What it implements

- **Identity resolution waterfall** — incoming signals are matched to canonical contacts by platform ID → email → LinkedIn URL. Unknown contacts are created (Level 1 sources) or rejected (Level 2/3).
- **Activity ledger** — every signal lands in an append-only log with deduplication by `(source, external_id)`.
- **Pipeline stage compute** — triggered after every activity write. Returns the highest qualifying tier with a signal in its recency window (AWARE: 30d, INTERESTED: 30d, EVALUATING: 60d, CLIENT: permanent).
- **Stage decay** — a `/cron/decay-stages` endpoint downgrades stages when windows expire. Call it daily.
- **Connection score** — 0-100 score based on recency + touchpoint count + platform diversity.
- **Memory API** — `/memory/{contact_id}` returns full relationship context: stage, score, last activity, signals in last 30 days, platforms seen on.
- **Webhook ingestion** — `/webhooks/rb2b` and `/webhooks/instantly` show the normalization pattern for two real GTM integrations.

---

## Quickstart

```bash
git clone https://github.com/bennetglinder1/proply-lite
cd proply-lite
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python main.py
```

API available at `http://localhost:8000`. Docs at `http://localhost:8000/docs`.

---

## The core pattern

```python
# 1. Signal arrives from any GTM tool
signal = { "email": "john@acme.com", "event": "email_replied", "source": "instantly" }

# 2. Resolve to canonical contact
contact_id = resolve_contact(conn, email=signal["email"], create_if_missing=True)

# 3. Log the activity (deduped)
log_activity(conn, contact_id, activity_type="email_reply", source="instantly", ...)

# 4. Stage recomputes automatically
stage = compute_pipeline_stage(conn, contact_id)  # → "interested"

# 5. Agent queries memory before acting
memory = GET /memory/{contact_id}
# → { stage: "interested", connection_score: 42, last_activity: {...}, ... }
```

---

## Endpoints

| Method | Path | What it does |
|---|---|---|
| `POST` | `/webhooks/rb2b` | Ingest RB2B website visitor signal |
| `POST` | `/webhooks/instantly` | Ingest Instantly email sequence signal |
| `GET` | `/memory/{contact_id}` | Get full relationship context for a contact |
| `GET` | `/contacts/search?q=&stage=` | Search contacts by name/email/company/stage |
| `POST` | `/cron/decay-stages` | Decay stages when recency windows expire (call daily) |

---

## What's missing (intentionally)

- Multi-tenancy — single workspace only
- Auth / API keys
- Fireflies, HubSpot, Gmail, LinkedIn, Calendly webhook handlers (same pattern as rb2b/instantly)
- ICP scoring (LLM prompt against contact enrichment data)
- Automation rules engine
- Enrichment (Apollo API)
- Postgres (replace SQLite for production)

Adding webhook handlers for other integrations follows the exact same pattern as `handle_rb2b` and `handle_instantly` — normalize the event to a canonical activity type, resolve the contact, log the activity.

---

## License

MIT
