"""
RFQ Chatbot — FastAPI Backend
Natural language → SQL → ClickHouse → Plain English

Uses OpenRouter API (drop-in OpenAI-compatible)
"""
import os
import json
import requests
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()

app = FastAPI()

# ── Config ────────────────────────────────────────────────────────────────────
CH_URL   = os.getenv("CH_URL",   "http://localhost:8123")
CH_USER  = os.getenv("CH_USER",  "default")
CH_PASS  = os.getenv("CH_PASS",  "admin123")

# ── LLM Provider: "ollama" for local, "openrouter" for API ──────────────────
LLM_PROVIDER = os.getenv("LLM_PROVIDER", "ollama")

# Ollama (local)
OLLAMA_URL   = os.getenv("OLLAMA_URL",  "http://localhost:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "mistral")

# OpenRouter (API)
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
OPENROUTER_URL     = "https://openrouter.ai/api/v1/chat/completions"
OPENROUTER_MODEL   = os.getenv("OPENROUTER_MODEL", "meta-llama/llama-3.3-70b-instruct:free")

# ── Table Schema ──────────────────────────────────────────────────────────────
TABLE_SCHEMA = """
Table: default.bt_rfq  (ClickHouse)

Columns:
- id (Int32) — primary key
- custom_rfq_id (String) — custom RFQ identifier
- rfq_id (String) — unique RFQ code e.g. "R2WYehSs5oPq05010"
- prf_id (Int32) — linked PRF id
- rqf_title (String) — title of the RFQ
- rqf_desc (String) — description
- currency (String) — currency code
- visibility (String) — "Public" or "Private"
- is_approval_required (Int32) — 1=yes, 0=no
- min_rating (Float64) — minimum vendor rating required
- parent_id (Int32) — parent RFQ id if nested
- vendor_id (Int32) — assigned vendor id
- expiry_date (DateTime) — when RFQ expires
- comments (String) — comments
- publish_date (DateTime) — when RFQ was published
- cdate (DateTime) — created date
- mdate (DateTime) — last modified date
- company_id (Int32) — company that created the RFQ
- customer_id (String) — customer identifier
- rfq_status (Int32) — 1=open, 2=closed, 3=draft, 4=cancelled
- rfq_quote_limit (Int32) — max number of quotes allowed
- approve_user_type (String) — who can approve
- automatic_approval_flow_id (Int32) — linked approval flow
"""

# ── LLM call (auto-routes to Ollama or OpenRouter) ────────────────────────────
def call_llm(system: str, user: str) -> str:
    if LLM_PROVIDER == "ollama":
        return _call_ollama(system, user)
    else:
        return _call_openrouter(system, user)

def _call_ollama(system: str, user: str) -> str:
    body = {
        "model": OLLAMA_MODEL,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user",   "content": user},
        ],
        "stream": False,
        "options": {"temperature": 0.1},
    }
    r = requests.post(f"{OLLAMA_URL}/api/chat", json=body, timeout=120)
    if r.status_code != 200:
        raise RuntimeError(f"Ollama error {r.status_code}: {r.text[:200]}")
    return r.json()["message"]["content"].strip()

def _call_openrouter(system: str, user: str) -> str:
    if not OPENROUTER_API_KEY:
        raise RuntimeError("OPENROUTER_API_KEY not set in .env")
    headers = {
        "Authorization": f"Bearer {OPENROUTER_API_KEY}",
        "Content-Type": "application/json",
        "HTTP-Referer": "http://localhost:8000",
    }
    body = {
        "model": OPENROUTER_MODEL,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user",   "content": user},
        ],
        "temperature": 0.1,
    }
    r = requests.post(OPENROUTER_URL, headers=headers, json=body, timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f"OpenRouter error {r.status_code}: {r.text[:200]}")
    return r.json()["choices"][0]["message"]["content"].strip()

# ── ClickHouse query ──────────────────────────────────────────────────────────
def run_query(sql: str):
    try:
        r = requests.post(
            CH_URL,
            data=sql + " FORMAT JSON",
            auth=(CH_USER, CH_PASS),
            timeout=30
        )
        if r.status_code != 200:
            return None, f"ClickHouse error: {r.text[:300]}"
        data = r.json()
        return data.get("data", []), None
    except Exception as e:
        return None, str(e)

# ── Step 1: Question → SQL ────────────────────────────────────────────────────
def generate_sql(question: str) -> str:
    system = """You are a ClickHouse SQL expert.
Return ONLY the raw SQL query. No markdown, no backticks, no explanation whatsoever.
Rules:
- Use ClickHouse syntax: count() not count(*), toYear(), toMonth() for dates
- Add LIMIT 100 unless the question asks for totals/counts/aggregations
- rfq_status: 1=open, 2=closed, 3=draft, 4=cancelled
- visibility: "Public" or "Private"
- Date columns: cdate (created), mdate (modified), expiry_date, publish_date"""

    user = f"""Schema:
{TABLE_SCHEMA}

Question: {question}

SQL:"""

    sql = call_llm(system, user)
    sql = sql.strip().strip("```").strip()
    if sql.lower().startswith("sql"):
        sql = sql[3:].strip()
    return sql

# ── Step 2: Results → Summary ─────────────────────────────────────────────────
def summarise(question: str, sql: str, results: list) -> str:
    if not results:
        return "No data found for your query."

    system = """You are a helpful data analyst.
Summarise query results clearly in plain English.
Be specific with numbers. Use bullet points for lists. Keep it concise."""

    sample = results[:50]
    note = f" (showing first 50 of {len(results)})" if len(results) > 50 else ""

    user = f"""Question: {question}
SQL: {sql}
Results{note}: {json.dumps(sample, indent=2, default=str)}

Answer:"""

    return call_llm(system, user)

# ── Request model ─────────────────────────────────────────────────────────────
class ChatRequest(BaseModel):
    question: str

# ── API endpoints ─────────────────────────────────────────────────────────────
@app.post("/api/chat")
async def chat(req: ChatRequest):
    question = req.question.strip()
    if not question:
        return {"error": "Empty question"}
    try:
        sql = generate_sql(question)
    except Exception as e:
        return {"error": f"SQL generation failed: {e}"}

    results, err = run_query(sql)
    if err:
        return {"error": err, "sql": sql}

    try:
        answer = summarise(question, sql, results)
    except Exception as e:
        return {"error": f"Summarisation failed: {e}", "sql": sql}

    return {
        "answer": answer,
        "sql": sql,
        "row_count": len(results),
        "raw": results[:5],
    }

@app.get("/api/health")
async def health():
    try:
        r = requests.get(f"{CH_URL}/ping", auth=(CH_USER, CH_PASS), timeout=3)
        ch_ok = r.status_code == 200
    except Exception:
        ch_ok = False
    model = OLLAMA_MODEL if LLM_PROVIDER == "ollama" else OPENROUTER_MODEL
    return {"clickhouse": "ok" if ch_ok else "error", "provider": LLM_PROVIDER, "model": model}

# ── Serve frontend ────────────────────────────────────────────────────────────
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/", response_class=HTMLResponse)
async def root():
    with open("static/index.html") as f:
        return f.read()