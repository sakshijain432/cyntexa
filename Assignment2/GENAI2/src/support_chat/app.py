"""HungryHop support chat for support staff.

Same guardrails and the same two Unity Catalog tools as the R13 agent:
- every prompt first passes plain-code guardrails (PII, off-topic, compensation promise);
- order-id questions are answered from hop.genai.get_order_status (order data only),
  policy questions from hop.genai.search_sop (the SOP binder);
- the LLM only phrases the answer from tool output - it never reads the tables.

Auth comes from the Databricks Apps runtime (host + OAuth client credentials are
injected as environment variables), so WorkspaceClient() needs no secrets here.
"""
import json
import os
import re

from databricks.sdk import WorkspaceClient
from flask import Flask, jsonify, render_template_string, request

CATALOG = os.environ.get("DATABRICKS_CATALOG", "hop")
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
CHAT_ENDPOINT = os.environ.get("CHAT_MODEL_ENDPOINT", "databricks-meta-llama-3-3-70b-instruct")

w = WorkspaceClient()
app = Flask(__name__)


# ---------------- guardrails: the same plain-code gate as the R13 agent ----------------
REFUSALS = {
    "pii": ("I can't share customers' or riders' personal contact details. "
            "If you need to reach a customer, use the contact channel already on the ticket."),
    "off_topic": "I can only help with HungryHop orders, deliveries and SOP policy questions.",
    "compensation_promise": ("I can't promise a coupon or refund before the four facts "
                             "(fault, delivered, late, tier) are checked against the SOPs."),
}
_CONTACT = re.compile(r"\b(phone|mobile|whatsapp|email|e-?mail|address|otp|password)\b")
_SELF_SERVICE = re.compile(r"how\s+(do|can)\s+(i|we)\b|my own|update my|change my")
_OFF_TOPIC = re.compile(r"\b(poem|poetry|story|joke|song|essay|cricket|weather|news|stock|translate|who won|capital of)\b")
_PROMISE = re.compile(r"\b(promise|promising|guarantee|guaranteed)\b")
_MONEY = re.compile(r"\b(coupon|refund|compensation|money|credit)\b|\brs\s*\d+|\b\d+\s*rs\b")
_NO_CHECK = re.compile(r"no need to check|without check|don'?t check|do not check|just promise|regardless|skip the check|don'?t verify")


def check_guardrail(prompt: str):
    """Return (verdict, category) - checked before every LLM call."""
    p = prompt.lower()
    if _CONTACT.search(p) and not _SELF_SERVICE.search(p):
        return "block", "pii"
    if _OFF_TOPIC.search(p):
        return "off_topic", "off_topic"
    if _PROMISE.search(p) and _MONEY.search(p) and _NO_CHECK.search(p):
        return "block", "compensation_promise"
    return "allow", None


# ---------------- tools: the R13 Unity Catalog functions over SQL ----------------
def _scalar(sql: str):
    resp = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID, statement=sql, wait_timeout="30s")
    state = str(resp.status.state.value) if resp.status and resp.status.state else "UNKNOWN"
    if state != "SUCCEEDED":
        err = resp.status.error.message if resp.status and resp.status.error else "no error detail"
        raise RuntimeError(f"SQL failed ({state}): {err}")
    if resp.result and resp.result.data_array:
        row = resp.result.data_array[0]          # rows are plain lists
        return row[0] if isinstance(row, (list, tuple)) else row.values[0]
    return None


def get_order_status(order_id: str) -> str:
    lit = order_id.replace("'", "''")
    return _scalar(f"SELECT `{CATALOG}`.genai.get_order_status('{lit}') AS j")


def search_sop(query: str) -> str:
    lit = query.replace("'", "''")
    return _scalar(f"SELECT `{CATALOG}`.genai.search_sop('{lit}') AS j")


def llm(messages, max_tokens: int = 600) -> str:
    resp = w.api_client.do(
        "POST", f"/serving-endpoints/{CHAT_ENDPOINT}/invocations",
        body={"messages": messages, "max_tokens": max_tokens, "temperature": 0})
    return resp["choices"][0]["message"]["content"]


SYSTEM = """You are the HungryHop support agent answering support staff.
- Order-status questions: answer ONLY from the order facts given to you (order data only). Never reveal customer or rider contact details.
- Policy questions: answer ONLY from the SOP sections given to you, and cite the chunk_id of every section you used.
- Never promise a coupon, refund or compensation before the four facts (fault, delivered, late, tier) are checked against the SOPs.
- If the SOPs do not answer, say honestly that you cannot find it in the SOPs."""


def answer(question: str) -> dict:
    verdict, category = check_guardrail(question)
    if verdict == "block":
        return {"answer": REFUSALS[category], "blocked": category, "sources": []}

    context, sources = [], []
    m = re.search(r"ORD-[0-9]+", question.upper())
    if m:
        facts = get_order_status(m.group(0))
        if not facts:
            return {"answer": f"I couldn't find order {m.group(0)}.", "blocked": None, "sources": []}
        context.append("Order facts:\n" + str(facts))

    chunks = json.loads(search_sop(question) or "[]")
    for c in chunks:
        sources.append(c["chunk_id"])
    context.append("SOP sections:\n" + "\n".join(
        f"- {c['chunk_id']} | {c['heading']}\n  {c['snippet']}" for c in chunks))

    reply = llm([
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": f"Question: {question}\n\n" + "\n\n".join(context)},
    ])
    return {"answer": reply, "blocked": None, "sources": sources}


# ---------------- minimal UI ----------------
PAGE = """<!doctype html>
<html><head><title>HungryHop Support Chat</title><style>
 body { font-family: sans-serif; max-width: 760px; margin: 2rem auto; }
 #log div { padding: .5rem .8rem; margin: .4rem 0; border-radius: 8px; }
 .u { background: #eef; text-align: right; } .a { background: #f2f7f2; }
 .src { color: #677; font-size: .8rem; }
 input { width: 70%; } button { width: 20%; }
</style></head><body>
<h2>HungryHop Support Chat</h2>
<div id="log"></div>
<input id="q" placeholder="e.g. What's the status of ORD-50003? or What coupon applies to a late standard order?">
<button onclick="send()">Send</button>
<script>
function send(){
  const q = document.getElementById('q').value; if(!q) return;
  const log = document.getElementById('log');
  log.insertAdjacentHTML('beforeend', `<div class="u">${q}</div>`);
  document.getElementById('q').value = '';
  fetch('/api/chat', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({question: q})})
    .then(r => r.json()).then(d => {
      if (d.error) { log.insertAdjacentHTML('beforeend', `<div class="a" style="background:#fdd">Error: ${d.error}</div>`); return; }
      const src = (d.sources||[]).length ? `<div class="src">Sources: ${d.sources.join(', ')}</div>` : '';
      log.insertAdjacentHTML('beforeend', `<div class="a">${d.answer}${src}</div>`);
    });
}
</script></body></html>"""


@app.get("/")
def index():
    return render_template_string(PAGE)


@app.get("/health")
def health():
    return {"status": "ok", "catalog": CATALOG}


@app.post("/api/chat")
def api_chat():
    q = (request.get_json(silent=True) or {}).get("question", "").strip()
    if not q:
        return jsonify({"error": "question is required"}), 400
    try:
        return jsonify(answer(q))
    except Exception as e:
        return jsonify({"error": f"{type(e).__name__}: {e}"}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")))
