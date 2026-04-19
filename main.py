"""
proply-lite — GTM Agent Memory Reference Implementation

Shows the core pattern: identity resolution + signal ingestion + stage compute + MCP endpoint.
Runs on SQLite. Educational only — not production-ready.

For the hosted version: https://goproply.com
For the architecture spec: https://github.com/bennetglinder1/proply-go-to-market-crm
"""

import sqlite3
import json
import re
from datetime import datetime, timedelta
from typing import Optional
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

DB_PATH = "proply_lite.db"


# ---------------------------------------------------------------------------
# Database setup
# ---------------------------------------------------------------------------

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS contacts (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            email       TEXT UNIQUE,
            linkedin_url TEXT,
            name        TEXT,
            company     TEXT,
            job_title   TEXT,
            pipeline_stage TEXT DEFAULT 'identified',
            connection_score INTEGER DEFAULT 0,
            created_at  TEXT DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS activity_log (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            contact_id    INTEGER REFERENCES contacts(id),
            activity_type TEXT NOT NULL,
            source        TEXT NOT NULL,
            external_id   TEXT,
            occurred_at   TEXT NOT NULL,
            title         TEXT,
            summary       TEXT,
            raw_data      TEXT,
            UNIQUE(source, external_id)
        );

        CREATE TABLE IF NOT EXISTS external_ids (
            contact_id   INTEGER REFERENCES contacts(id),
            platform     TEXT NOT NULL,
            external_id  TEXT NOT NULL,
            UNIQUE(platform, external_id)
        );
    """)
    conn.commit()
    conn.close()


# ---------------------------------------------------------------------------
# Signal taxonomy
# ---------------------------------------------------------------------------

AWARE_SIGNALS = {
    "website_visit", "email_opened", "linkedin_view",
    "social_engagement", "ad_impression", "newsletter_signup",
}

INTERESTED_SIGNALS = {
    "email_reply", "linkedin_message", "linkedin_connected",
    "content_download", "community_joined", "event_attended", "website_revisit",
}

EVALUATING_SIGNALS = {
    "meeting_held", "meeting_scheduled", "pricing_page_visit",
    "proposal_sent", "proposal_viewed", "outbound_positive_reply",
    "deal_created", "trial_started",
}

CLIENT_SIGNALS = {
    "proposal_signed", "deal_won", "payment_received",
}

# Sources allowed to create new contacts (Level 1 only)
LEVEL_1_SOURCES = {"rb2b", "instantly", "apollo", "linkedin", "hubspot", "pipedrive"}


# ---------------------------------------------------------------------------
# Identity resolution
# ---------------------------------------------------------------------------

def normalize_email(email: str) -> str:
    return email.strip().lower() if email else ""


def normalize_linkedin(url: str) -> str:
    if not url:
        return ""
    url = url.strip().rstrip("/")
    url = re.sub(r"https?://(www\.)?linkedin\.com/in/", "", url)
    return url.lower()


def resolve_contact(
    conn: sqlite3.Connection,
    email: Optional[str] = None,
    linkedin_url: Optional[str] = None,
    platform: Optional[str] = None,
    platform_id: Optional[str] = None,
    create_if_missing: bool = False,
    name: Optional[str] = None,
    company: Optional[str] = None,
    job_title: Optional[str] = None,
) -> Optional[int]:
    """
    Identity resolution waterfall:
    1. Match by external platform ID
    2. Match by email (normalized)
    3. Match by LinkedIn URL
    4. Create if allowed, else return None
    """
    contact_id = None

    # Step 1: external ID match
    if platform and platform_id:
        row = conn.execute(
            "SELECT contact_id FROM external_ids WHERE platform=? AND external_id=?",
            (platform, platform_id),
        ).fetchone()
        if row:
            contact_id = row["contact_id"]

    # Step 2: email match
    if not contact_id and email:
        norm = normalize_email(email)
        row = conn.execute(
            "SELECT id FROM contacts WHERE email=?", (norm,)
        ).fetchone()
        if row:
            contact_id = row["id"]

    # Step 3: LinkedIn URL match
    if not contact_id and linkedin_url:
        norm = normalize_linkedin(linkedin_url)
        row = conn.execute(
            "SELECT id FROM contacts WHERE linkedin_url=?", (norm,)
        ).fetchone()
        if row:
            contact_id = row["id"]

    # Step 4: create or reject
    if not contact_id:
        if not create_if_missing:
            return None
        norm_email = normalize_email(email) if email else None
        norm_li = normalize_linkedin(linkedin_url) if linkedin_url else None
        cur = conn.execute(
            "INSERT INTO contacts (email, linkedin_url, name, company, job_title) VALUES (?,?,?,?,?)",
            (norm_email, norm_li, name, company, job_title),
        )
        contact_id = cur.lastrowid
    else:
        # Merge: fill in any blank fields, never overwrite
        updates = {}
        if email and not conn.execute("SELECT email FROM contacts WHERE id=? AND email IS NOT NULL", (contact_id,)).fetchone():
            updates["email"] = normalize_email(email)
        if name:
            row = conn.execute("SELECT name FROM contacts WHERE id=?", (contact_id,)).fetchone()
            if not row["name"]:
                updates["name"] = name
        if company:
            row = conn.execute("SELECT company FROM contacts WHERE id=?", (contact_id,)).fetchone()
            if not row["company"]:
                updates["company"] = company
        if updates:
            set_clause = ", ".join(f"{k}=?" for k in updates)
            conn.execute(
                f"UPDATE contacts SET {set_clause} WHERE id=?",
                (*updates.values(), contact_id),
            )

    # Store external ID if provided
    if platform and platform_id and contact_id:
        conn.execute(
            "INSERT OR IGNORE INTO external_ids (contact_id, platform, external_id) VALUES (?,?,?)",
            (contact_id, platform, platform_id),
        )

    return contact_id


# ---------------------------------------------------------------------------
# Stage compute
# ---------------------------------------------------------------------------

def compute_pipeline_stage(conn: sqlite3.Connection, contact_id: int) -> str:
    """
    Compute stage from activity ledger.
    Returns the highest qualifying tier with a signal within its recency window.
    CLIENT is permanent. EVALUATING = 60 days. INTERESTED/AWARE = 30 days.
    """
    now = datetime.utcnow()
    window_30 = (now - timedelta(days=30)).isoformat()
    window_60 = (now - timedelta(days=60)).isoformat()

    def has_signal(signal_set: set, since: str) -> bool:
        placeholders = ",".join("?" * len(signal_set))
        row = conn.execute(
            f"SELECT 1 FROM activity_log WHERE contact_id=? AND activity_type IN ({placeholders}) AND occurred_at >= ? LIMIT 1",
            (contact_id, *signal_set, since),
        ).fetchone()
        return row is not None

    def has_client_signal() -> bool:
        placeholders = ",".join("?" * len(CLIENT_SIGNALS))
        row = conn.execute(
            f"SELECT 1 FROM activity_log WHERE contact_id=? AND activity_type IN ({placeholders}) LIMIT 1",
            (contact_id, *CLIENT_SIGNALS),
        ).fetchone()
        return row is not None

    if has_client_signal():
        return "client"
    if has_signal(EVALUATING_SIGNALS, window_60):
        return "evaluating"
    if has_signal(INTERESTED_SIGNALS, window_30):
        return "interested"
    if has_signal(AWARE_SIGNALS, window_30):
        return "aware"
    return "identified"


def update_stage(conn: sqlite3.Connection, contact_id: int):
    stage = compute_pipeline_stage(conn, contact_id)
    conn.execute(
        "UPDATE contacts SET pipeline_stage=? WHERE id=?", (stage, contact_id)
    )


# ---------------------------------------------------------------------------
# Connection score
# ---------------------------------------------------------------------------

def compute_connection_score(conn: sqlite3.Connection, contact_id: int) -> int:
    """
    0-100 score based on recency, touchpoint count, and platform diversity.
    """
    now = datetime.utcnow()
    activities = conn.execute(
        "SELECT activity_type, source, occurred_at FROM activity_log WHERE contact_id=? ORDER BY occurred_at DESC",
        (contact_id,),
    ).fetchall()

    if not activities:
        return 0

    latest = datetime.fromisoformat(activities[0]["occurred_at"])
    days_ago = (now - latest).days

    if days_ago <= 7:
        recency = 40
    elif days_ago <= 30:
        recency = 25
    elif days_ago <= 90:
        recency = 10
    else:
        recency = 0

    touchpoints = min(len(activities), 7) * 5

    unique_sources = len({a["source"] for a in activities})
    platform_diversity = min(unique_sources * 8, 25)

    return recency + touchpoints + platform_diversity


# ---------------------------------------------------------------------------
# Activity logging
# ---------------------------------------------------------------------------

def log_activity(
    conn: sqlite3.Connection,
    contact_id: int,
    activity_type: str,
    source: str,
    external_id: Optional[str],
    occurred_at: str,
    title: Optional[str] = None,
    summary: Optional[str] = None,
    raw_data: Optional[dict] = None,
):
    try:
        conn.execute(
            """
            INSERT OR IGNORE INTO activity_log
              (contact_id, activity_type, source, external_id, occurred_at, title, summary, raw_data)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (
                contact_id,
                activity_type,
                source,
                external_id,
                occurred_at,
                title,
                summary,
                json.dumps(raw_data) if raw_data else None,
            ),
        )
    except sqlite3.IntegrityError:
        pass  # Duplicate — safe to ignore

    update_stage(conn, contact_id)
    score = compute_connection_score(conn, contact_id)
    conn.execute(
        "UPDATE contacts SET connection_score=? WHERE id=?", (score, contact_id)
    )


# ---------------------------------------------------------------------------
# Webhook ingestion
# ---------------------------------------------------------------------------

class RB2BPayload(BaseModel):
    email: str
    name: Optional[str] = None
    company: Optional[str] = None
    page_url: str
    visitor_id: str
    occurred_at: Optional[str] = None


class InstantlyPayload(BaseModel):
    email: str
    name: Optional[str] = None
    event_type: str  # email_opened | email_replied | lead_interested
    message_body: Optional[str] = None
    external_id: str
    occurred_at: Optional[str] = None


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="proply-lite",
    description="GTM agent memory reference implementation",
    lifespan=lifespan,
)


@app.post("/webhooks/rb2b")
def handle_rb2b(payload: RB2BPayload):
    """Ingest RB2B website visitor signal."""
    url = payload.page_url.lower()
    pricing_keywords = ["/pricing", "/plans", "/upgrade", "/compare", "/vs", "/alternative"]

    if any(kw in url for kw in pricing_keywords):
        activity_type = "pricing_page_visit"
    else:
        activity_type = "website_visit"

    conn = get_db()
    try:
        contact_id = resolve_contact(
            conn,
            email=payload.email,
            create_if_missing=True,
            name=payload.name,
            company=payload.company,
            platform="rb2b",
            platform_id=payload.visitor_id,
        )
        log_activity(
            conn,
            contact_id=contact_id,
            activity_type=activity_type,
            source="rb2b",
            external_id=payload.visitor_id,
            occurred_at=payload.occurred_at or datetime.utcnow().isoformat(),
            title=f"Visited {payload.page_url}",
        )
        conn.commit()
        return {"ok": True, "contact_id": contact_id, "stage": compute_pipeline_stage(conn, contact_id)}
    finally:
        conn.close()


@app.post("/webhooks/instantly")
def handle_instantly(payload: InstantlyPayload):
    """Ingest Instantly cold email signal."""
    mapping = {
        "email_opened": "email_opened",
        "email_replied": "email_reply",
        "lead_interested": "outbound_positive_reply",
    }
    activity_type = mapping.get(payload.event_type)
    if not activity_type:
        return {"ok": True, "skipped": f"unhandled event: {payload.event_type}"}

    conn = get_db()
    try:
        contact_id = resolve_contact(
            conn,
            email=payload.email,
            create_if_missing=True,
            name=payload.name,
            platform="instantly",
            platform_id=payload.external_id,
        )
        log_activity(
            conn,
            contact_id=contact_id,
            activity_type=activity_type,
            source="instantly",
            external_id=payload.external_id,
            occurred_at=payload.occurred_at or datetime.utcnow().isoformat(),
            title=f"Instantly: {payload.event_type}",
            summary=payload.message_body,
        )
        conn.commit()
        return {"ok": True, "contact_id": contact_id, "stage": compute_pipeline_stage(conn, contact_id)}
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Memory API (queried by agents)
# ---------------------------------------------------------------------------

@app.get("/memory/{contact_id}")
def get_memory(contact_id: int):
    """
    The core agent query endpoint.
    Returns full relationship context for a contact.
    """
    conn = get_db()
    try:
        contact = conn.execute(
            "SELECT * FROM contacts WHERE id=?", (contact_id,)
        ).fetchone()
        if not contact:
            raise HTTPException(status_code=404, detail="Contact not found")

        activities = conn.execute(
            """
            SELECT activity_type, source, occurred_at, title, summary
            FROM activity_log
            WHERE contact_id=?
            ORDER BY occurred_at DESC
            LIMIT 20
            """,
            (contact_id,),
        ).fetchall()

        now = datetime.utcnow()
        window_30 = (now - timedelta(days=30)).isoformat()

        signals_30d = conn.execute(
            "SELECT COUNT(*) as count FROM activity_log WHERE contact_id=? AND occurred_at >= ?",
            (contact_id, window_30),
        ).fetchone()["count"]

        platforms = conn.execute(
            "SELECT DISTINCT source FROM activity_log WHERE contact_id=?",
            (contact_id,),
        ).fetchall()

        return {
            "contact_id": contact_id,
            "name": contact["name"],
            "email": contact["email"],
            "company": contact["company"],
            "job_title": contact["job_title"],
            "pipeline_stage": contact["pipeline_stage"],
            "connection_score": contact["connection_score"],
            "last_activity": dict(activities[0]) if activities else None,
            "activities_30d": signals_30d,
            "platforms": [p["source"] for p in platforms],
            "recent_activities": [dict(a) for a in activities[:5]],
        }
    finally:
        conn.close()


@app.get("/contacts/search")
def search_contacts(q: str = "", stage: Optional[str] = None, limit: int = 20):
    """Search contacts by name, email, or company. Optionally filter by stage."""
    conn = get_db()
    try:
        query = "SELECT * FROM contacts WHERE 1=1"
        params = []

        if q:
            query += " AND (name LIKE ? OR email LIKE ? OR company LIKE ?)"
            like = f"%{q}%"
            params.extend([like, like, like])

        if stage:
            query += " AND pipeline_stage=?"
            params.append(stage)

        query += " ORDER BY connection_score DESC LIMIT ?"
        params.append(limit)

        rows = conn.execute(query, params).fetchall()
        return {"contacts": [dict(r) for r in rows]}
    finally:
        conn.close()


@app.post("/cron/decay-stages")
def decay_stages():
    """
    Daily cron: downgrade stages when recency windows have expired.
    In production this runs as a scheduled job.
    """
    conn = get_db()
    now = datetime.utcnow()
    window_30 = (now - timedelta(days=30)).isoformat()
    window_60 = (now - timedelta(days=60)).isoformat()

    updated = 0
    contacts = conn.execute("SELECT id FROM contacts WHERE pipeline_stage != 'client'").fetchall()

    for row in contacts:
        cid = row["id"]
        new_stage = compute_pipeline_stage(conn, cid)
        current = conn.execute("SELECT pipeline_stage FROM contacts WHERE id=?", (cid,)).fetchone()["pipeline_stage"]
        if new_stage != current:
            conn.execute("UPDATE contacts SET pipeline_stage=? WHERE id=?", (new_stage, cid))
            updated += 1

    conn.commit()
    conn.close()
    return {"ok": True, "contacts_updated": updated}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
