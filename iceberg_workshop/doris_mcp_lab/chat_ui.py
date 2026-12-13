"""Local Gradio chat for the notebook's OpenAI SDK / official Doris MCP client.

Import and construction do not call a model, MCP, or Doris. Credentials stay in
server-side callback closures, never in Gradio component defaults or State.
The visible transcript is for reading; every backend question is independent.
"""
from __future__ import annotations

import html
import json
import os
import re
from pathlib import Path

from .natural_language import DEFAULT_MODEL, ask_doris_sync

SAMPLES = [
    "כמה אירועים תקינים וכמה פניות ייחודיות יש בנתונים?",
    "הצג את מספר האירועים ואת מספר הפניות הייחודיות לפי עדיפות בעת האירוע.",
    "כמה פניות ייחודיות מופיעות באירועים בעדיפות גבוהה?",
    "מה ההבדל בין מספר אירועים למספר פניות ייחודיות?",
    "האם אפשר לדעת כמה פניות פתוחות כרגע מתוך הטבלה הזו?",
]

CHAT_CSS = """
.gradio-container { font-family: Arial, sans-serif; max-width: 1100px !important; }
.doris-rtl, .doris-rtl label, .doris-rtl p, .doris-rtl h1,
.doris-rtl h2, .doris-rtl h3, .doris-rtl button,
.doris-rtl .message, .doris-rtl .prose, .doris-rtl .prose p {
    direction: rtl; text-align: right;
}
#doris-question textarea, #doris-question input {
    direction: rtl; text-align: right; unicode-bidi: plaintext;
}
#doris-chat .message, #doris-chat .prose {
    direction: rtl; text-align: right; unicode-bidi: plaintext;
}
#doris-examples input { direction: rtl; text-align: right; }
#doris-model input, #doris-sql, #doris-sql *, #doris-evidence,
#doris-evidence *, .doris-ltr, .doris-ltr * {
    direction: ltr; text-align: left;
}
#doris-status { min-height: 2.5em; }
.doris-heading { margin: 0 0 0.35em; color: #193b50; }
.doris-explanation { margin-top: 0.25em; color: #526c7d; line-height: 1.65; }
"""

READY = "מוכן לשאלה. כל שאלה נבדקת בנפרד מול נתוני המעבדה."
NO_KEY = "לא נמצא מפתח OpenAI. עדכנו את קובץ .env והריצו מחדש את תאים 11.1 ו־11.2."
BUSY = "בודק את הסכמה ושואל את Doris דרך MCP... המתינו לסיום הבקשה."
STATUS_LABELS = {
    "LIVE_MCP_ANSWER": "התקבלה תשובה עם נתונים שנקראו דרך MCP.",
    "MODEL_EXPLANATION_ONLY": "התקבל הסבר על מבנה הנתונים או על הגדרות התרגיל.",
    "CLARIFICATION_REQUIRED": "נדרשת הבהרה; כללו אותה בשאלה הבאה.",
    "INSUFFICIENT_EVIDENCE": "אין תוצאת נתונים מספקת לאישור תשובה מספרית.",
}


def _gradio():
    try:
        import gradio as gr
    except ImportError:
        raise RuntimeError(
            "Install doris_mcp_lab/requirements.txt, including Gradio, in the selected notebook kernel."
        ) from None
    return gr


def _allow_loopback_without_proxy():
    """Keep Gradio's local startup request out of external HTTP proxies."""
    exclusions = []
    for name in ("NO_PROXY", "no_proxy"):
        for value in os.environ.get(name, "").split(","):
            value = value.strip()
            if value and value not in exclusions:
                exclusions.append(value)
    for host in ("localhost", "127.0.0.1", "::1"):
        if host not in exclusions:
            exclusions.append(host)
    os.environ["NO_PROXY"] = os.environ["no_proxy"] = ",".join(exclusions)


def create_chat_interface(*, config, api_key, model=None):
    """Construct Blocks without starting a server or an external request.

    The key exists only in the server-side callback closure, not a component or
    gr.State. Use launch_chat_interface for the notebook launch settings.
    """
    gr = _gradio()
    key = api_key.strip() if isinstance(api_key, str) else ""
    has_key = bool(key)
    secrets = tuple(value for value in (key, getattr(config, "password", "")) if value)

    def redact_text(value):
        text = str(value)
        for secret in secrets:
            text = text.replace(secret, "[REDACTED]")
        text = re.sub(r"\bsk-[A-Za-z0-9_-]{8,}\b", "[REDACTED]", text)
        return re.sub(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b",
                      "[REDACTED JWT]", text)

    def display_text(value):
        # Gradio 6 sanitizes HTML even with render_markdown=False; escape first
        # so permitted tags, entities, and URLs remain literal message text.
        return html.escape(redact_text(value))

    def status_html(value):
        return '<div dir="rtl" style="text-align:right;white-space:pre-wrap">' + display_text(value) + '</div>'

    def display_history(history):
        # Browser history is displayed only and is never sent to the LLM.
        # Component/media payloads are omitted: this UI accepts text messages.
        result = []
        if isinstance(history, list):
            for item in history[-40:]:
                if not isinstance(item, dict) or item.get("role") not in {"user", "assistant"}:
                    continue
                content = item.get("content")
                # Gradio 6 preprocesses strings into [{"type": "text", "text": ...}].
                if isinstance(content, list):
                    content = "\n".join(part["text"] for part in content if isinstance(part, dict)
                                        and part.get("type") == "text" and isinstance(part.get("text"), str))
                if isinstance(content, str):
                    # Our previous outputs are already escaped. Decode one layer
                    # before re-escaping to keep repeated Gradio round trips stable.
                    result.append({"role": item["role"],
                                   "content": display_text(html.unescape(content)[:24000])})
        return result

    def trace_outputs(result):
        trace = result.get("tool_trace", [])
        sql = []
        if isinstance(trace, list):
            for call in trace:
                if not isinstance(call, dict):
                    continue
                arguments = call.get("arguments", {})
                if isinstance(arguments, dict):
                    for name in ("sql", "query", "query_sql"):
                        value = arguments.get(name)
                        if isinstance(value, str) and value.strip() and value not in sql:
                            sql.append(value)
        evidence = {
            "status": result.get("status"), "model": result.get("model"),
            "query_evidence_available": result.get("query_evidence_available"),
            "usage": result.get("usage"), "llm_requests": result.get("llm_requests"),
            "tool_trace": trace,
        }
        usage = result.get("usage") or {}
        counters = [f"{label}: {usage.get(name, 0)}" for label, name in (
            ("קלט", "input_tokens"), ("פלט", "output_tokens"), ("סה״כ", "total_tokens"))]
        usage_text = "טוקנים — " + " | ".join(counters) + f" | בקשות API: {result.get('llm_requests', 0)}"
        return (redact_text("\n\n".join(sql)),
                redact_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str)),
                status_html(usage_text))

    def respond(question, history, selected_model):
        """Yield immediate progress, then the redacted result of the real client."""
        messages = display_history(history)
        question = question.strip() if isinstance(question, str) else ""
        selected_model = selected_model.strip() if isinstance(selected_model, str) else ""

        def output(text, state, sql="", evidence="", usage="", busy=False):
            available = has_key and not busy
            return (gr.update(value=text, interactive=available), list(messages),
                    status_html(state), sql, evidence, usage,
                    gr.update(interactive=available), gr.update(interactive=not busy),
                    gr.update(interactive=available), gr.update(interactive=not busy))

        if not has_key:
            yield output(question, NO_KEY)
            return
        if not question or not selected_model:
            yield output(question, "יש למלא שאלה ושם מודל לפני השליחה.")
            return
        if len(question) > 4000:
            yield output(question, "יש לקצר את השאלה ל־4,000 תווים לכל היותר.")
            return
        messages.append({"role": "user", "content": display_text(question)})
        yield output("", BUSY, busy=True)
        try:
            result = ask_doris_sync(question, config=config, api_key=key, model=selected_model)
            if not isinstance(result, dict) or not isinstance(result.get("answer_he"), str):
                raise RuntimeError("לא התקבלה תשובה תקינה מהלקוח.")
            messages.append({"role": "assistant", "content": display_text(result["answer_he"])})
            sql, evidence, usage = trace_outputs(result)
            state = STATUS_LABELS.get(result.get("status"), "הבקשה הסתיימה; עיינו בפרטי הקריאות.")
            yield output("", state, sql, evidence, usage)
        except Exception as exc:
            messages.append({"role": "assistant", "content": "הבקשה לא הושלמה.\n" + display_text(exc)})
            yield output("", "הבקשה לא הושלמה. בדקו את ההודעה בצ׳אט ונסו שוב.")

    with gr.Blocks(title="Doris MCP — שאלות בעברית", analytics_enabled=False, fill_width=True) as demo:
        gr.HTML('<h1 class="doris-heading" dir="rtl">שאלות בעברית על הנתונים ב־Doris</h1>'
                '<p class="doris-explanation" dir="rtl">OpenAI SDK ושרת MCP הרשמי של Doris</p>'
                '<p class="doris-explanation" dir="rtl">ההודעות נשמרות בתצוגה בלבד. '
                'כל שאלה נשלחת בנפרד, ללא תוכן השאלות הקודמות.</p>', elem_classes="doris-rtl")
        model_box = gr.Textbox(value=model or DEFAULT_MODEL, label="מודל OpenAI",
                               max_lines=1, elem_id="doris-model", elem_classes="doris-rtl")
        chat = gr.Chatbot(value=[], label="השיחה", rtl=True, height=410,
                          render_markdown=False, sanitize_html=True, buttons=["copy"],
                          allow_tags=False, allow_file_downloads=False,
                          elem_id="doris-chat", elem_classes="doris-rtl")
        examples = gr.Dropdown(choices=SAMPLES, label="שאלות לדוגמה", value=None,
                               interactive=has_key, elem_id="doris-examples", elem_classes="doris-rtl")
        question = gr.Textbox(label="השאלה שלכם", placeholder="כתבו שאלה מלאה על נתוני התרגיל...",
                              lines=1, max_lines=6, rtl=True, text_align="right", interactive=has_key,
                              elem_id="doris-question", elem_classes="doris-rtl")
        with gr.Row(elem_classes="doris-rtl"):
            ask = gr.Button("שאל את Doris", variant="primary", interactive=has_key, elem_id="doris-ask")
            clear = gr.Button("ניקוי התצוגה", elem_id="doris-clear")
        status = gr.HTML(status_html(READY if has_key else NO_KEY), elem_id="doris-status", elem_classes="doris-rtl")
        with gr.Accordion("פרטי השאילתה האחרונה: SQL, כלי MCP וטוקנים", open=False, elem_classes="doris-rtl"):
            usage = gr.HTML("", elem_classes="doris-rtl")
            sql = gr.Code(value="", language="sql", label="SQL שבוצע", interactive=False,
                          elem_id="doris-sql", elem_classes="doris-ltr")
            evidence = gr.Code(value="", language="json", label="קריאות MCP ותוצאות הנתונים",
                               interactive=False, elem_id="doris-evidence", elem_classes="doris-ltr")
        outputs = [question, chat, status, sql, evidence, usage, ask, model_box, examples, clear]
        gr.on(triggers=[ask.click, question.submit], fn=respond,
              inputs=[question, chat, model_box], outputs=outputs,
              concurrency_limit=1, concurrency_id="doris-question", trigger_mode="once",
              api_name="ask_doris", api_visibility="private")
        examples.change(fn=lambda selected: selected or "", inputs=examples, outputs=question,
                        queue=False, api_visibility="private")
        clear.click(fn=lambda: ([], "", "", "", status_html(READY if has_key else NO_KEY)),
                    outputs=[chat, sql, evidence, usage, status], queue=False, api_visibility="private")
    return demo


def launch_chat_interface(*, config, api_key, model=None, previous=None, inline=True):
    """Replace the previous local app and return immediately to the notebook.

    Gradio chooses a free port from its local range. The actual address is in
    demo.local_url. demo.close() stops only this UI server, not Docker.
    """
    if previous is not None:
        previous.close()
    _allow_loopback_without_proxy()
    gr = _gradio()
    demo = create_chat_interface(config=config, api_key=api_key, model=model)
    demo.queue(default_concurrency_limit=1, max_size=8)
    try:
        demo.launch(server_name="127.0.0.1", server_port=None, share=False,
                    inline=bool(inline), inbrowser=False, prevent_thread_lock=True,
                    show_error=False, quiet=True, css=CHAT_CSS,
                    theme=gr.themes.Default(font=["Arial", "sans-serif"], font_mono=["Consolas", "monospace"]),
                    footer_links=[], run_history=False, enable_monitoring=False,
                    ssr_mode=False, mcp_server=False,
                    blocked_paths=[str(Path(__file__).resolve().parents[2])])
    except Exception:
        demo.close()
        raise
    print("Gradio chat:", demo.local_url)
    return demo
