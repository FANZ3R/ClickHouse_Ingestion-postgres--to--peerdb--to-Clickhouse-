"""
Vipani Data Chatbot — FastAPI Backend
Natural language → SQL → ClickHouse → Plain English
Supports all 269 tables via schemas.json
"""
import os
import json
import requests
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from dotenv import load_dotenv
from pathlib import Path

load_dotenv()

app = FastAPI()

# ── Config ────────────────────────────────────────────────────────────────────
CH_URL      = os.getenv("CH_URL",   "http://localhost:8123")
CH_USER     = os.getenv("CH_USER",  "default")
CH_PASS     = os.getenv("CH_PASS",  "admin123")
CH_DATABASE = os.getenv("CH_DATABASE", "default")

LLM_PROVIDER       = os.getenv("LLM_PROVIDER", "ollama")
OLLAMA_URL         = os.getenv("OLLAMA_URL",  "http://localhost:11434")
OLLAMA_MODEL       = os.getenv("OLLAMA_MODEL", "qwen2.5-coder:7b")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
OPENROUTER_URL     = "https://openrouter.ai/api/v1/chat/completions"
OPENROUTER_MODEL   = os.getenv("OPENROUTER_MODEL", "meta-llama/llama-3.3-70b-instruct:free")

# ── Load schemas ──────────────────────────────────────────────────────────────
SCHEMAS_FILE = Path(__file__).parent / "schemas.json"

def load_schemas() -> dict:
    if SCHEMAS_FILE.exists():
        with open(SCHEMAS_FILE) as f:
            return json.load(f)
    return {}

def build_schema_context(schemas: dict, max_tables: int = 60) -> str:
    """Build a compact schema string for the LLM prompt."""
    lines = [f"Database: {CH_DATABASE} (ClickHouse)\n"]
    lines.append("Key tables and columns:\n")
    for i, (table, info) in enumerate(schemas.items()):
        if i >= max_tables:
            lines.append(f"... and {len(schemas) - max_tables} more tables\n")
            break
        cols = info.get("columns", [])
        col_str = ", ".join(
            f"{c['name']}({c['type'].replace('Nullable(','').replace(')','').split('(')[0]})"
            for c in cols[:15]
        )
        if len(cols) > 15:
            col_str += f" +{len(cols)-15} more"
        lines.append(f"  {table}: {col_str}")
    return "\n".join(lines)

def get_relevant_tables(question: str, schemas: dict) -> str:
    """Return schema context focused on tables likely relevant to the question."""
    q_lower = question.lower()
    scored = []
    for table, info in schemas.items():
        score = 0
        t_lower = table.lower()
        # Direct table name match
        if any(word in t_lower for word in q_lower.split() if len(word) > 3):
            score += 10
        # Column name match
        for col in info.get("columns", []):
            if any(word in col["name"].lower() for word in q_lower.split() if len(word) > 3):
                score += 2
        scored.append((score, table, info))

    scored.sort(reverse=True)
    # Always include top matches + a broad sample
    top = [x for x in scored if x[0] > 0][:15]
    rest = [x for x in scored if x[0] == 0][:10]
    selected = top + rest

    lines = [f"Database: {CH_DATABASE} (ClickHouse)\n\nRelevant tables:\n"]
    for _, table, info in selected:
        cols = info.get("columns", [])
        col_str = ", ".join(
            f"{c['name']} {c['type'].replace('Nullable(','').replace(')','')}"
            for c in cols[:20]
        )
        if len(cols) > 20:
            col_str += f" ... +{len(cols)-20} more cols"
        lines.append(f"\nTable: {table}\nColumns: {col_str}")

    return "\n".join(lines)

# ── LLM call ──────────────────────────────────────────────────────────────────
def call_llm(system: str, user: str) -> str:
    if LLM_PROVIDER == "ollama":
        return _call_ollama(system, user)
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
def generate_sql(question: str, schema_context: str) -> str:
    system = """You are a ClickHouse SQL query generator. Your ONLY job is to output a single SQL SELECT statement.

CRITICAL RULES - VIOLATIONS WILL BREAK THE SYSTEM:
1. Output ONLY the SQL query. Nothing else. No explanations. No prose. No apologies.
2. Do NOT say "the table doesn't exist" - trust the schema provided.
3. Do NOT use markdown. No ```sql fences. Just raw SQL.
4. One statement only. No semicolons at the end.

ClickHouse syntax:
- count() not count(*)  
- toYear(), toMonth(), toDate() for dates
- Backticks for mixed-case table names: `userApis_user`
- LIMIT 100 unless aggregating
- cdate = created date, mdate = modified date

START YOUR RESPONSE WITH: SELECT"""

    user = f"""{schema_context}

Question: {question}

SQL:"""

    sql = call_llm(system, user)
    sql = sql.strip().strip("```").strip()
    if sql.lower().startswith("sql"):
        sql = sql[3:].strip()
    # Remove any remaining markdown fences
    sql = sql.replace("```sql", "").replace("```", "").strip()

    # If LLM returned prose instead of SQL, extract the SELECT statement
    import re as _re
    select_match = _re.search(r'(SELECT.*?)(?:;|$)', sql, _re.IGNORECASE | _re.DOTALL)
    if select_match:
        sql = select_match.group(1).strip()
    else:
        # ClickHouse disallows multi-statements — keep only the first
        statements = [s.strip() for s in sql.split(";") if s.strip()]
        sql = statements[0] if statements else sql

    return sql

# ── Step 2: Results → Summary ─────────────────────────────────────────────────
def summarise(question: str, sql: str, results: list) -> str:
    if not results:
        return "No data found for your query."

    system = """You are a helpful data analyst for Vipani, a B2B procurement platform.
Summarise query results clearly and concisely in plain English.
Be specific with numbers. Use bullet points for lists. Keep it under 150 words."""

    sample = results[:50]
    note = f" (showing first 50 of {len(results)})" if len(results) > 50 else ""

    user = f"""Question: {question}
SQL used: {sql}
Results{note}: {json.dumps(sample, indent=2, default=str)}

Answer:"""

    return call_llm(system, user)

# ── Request models ────────────────────────────────────────────────────────────
class ChatRequest(BaseModel):
    question: str

class TablesRequest(BaseModel):
    search: str = ""

# ── API endpoints ─────────────────────────────────────────────────────────────
@app.post("/api/chat")
async def chat(req: ChatRequest):
    question = req.question.strip()
    if not question:
        return {"error": "Empty question"}

    schemas = load_schemas()
    schema_context = get_relevant_tables(question, schemas)

    try:
        sql = generate_sql(question, schema_context)
    except Exception as e:
        return {"error": f"SQL generation failed: {e}"}

    results, err = run_query(sql)
    if err:
        return {"error": err, "sql": sql}

    try:
        answer = summarise(question, sql, results)
    except Exception as e:
        return {"error": f"Summarisation failed: {e}", "sql": sql, "row_count": len(results)}

    return {
        "answer": answer,
        "sql": sql,
        "row_count": len(results),
        "raw": results[:10],
    }

@app.get("/api/tables")
async def get_tables():
    schemas = load_schemas()
    result = []
    for table, info in schemas.items():
        cols = info.get("columns", [])
        result.append({
            "name": table,
            "column_count": len(cols),
            "columns": [c["name"] for c in cols[:5]],
        })
    return {"tables": result, "total": len(result)}

@app.get("/api/health")
async def health():
    try:
        r = requests.get(f"{CH_URL}/ping", auth=(CH_USER, CH_PASS), timeout=3)
        ch_ok = r.status_code == 200
    except Exception:
        ch_ok = False

    schemas = load_schemas()
    model = OLLAMA_MODEL if LLM_PROVIDER == "ollama" else OPENROUTER_MODEL

    return {
        "clickhouse": "ok" if ch_ok else "error",
        "provider": LLM_PROVIDER,
        "model": model,
        "tables_loaded": len(schemas),
    }

# ── Serve frontend ────────────────────────────────────────────────────────────
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/", response_class=HTMLResponse)
async def root():
    with open("static/index.html") as f:
        return f.read()