"""Local Hebrew Gradio UI for the notebook's existing Ontop lab.

Construction is offline. The API key belongs only to server-side closures;
neither component defaults nor Gradio State contain credentials. Chat history
is display-only and is never passed to the natural-language client.

``launch_chat_interface`` binds to loopback and serializes UI/API requests. Its
local, undocumented ``/ask`` API accepts ``question``, optional ``model`` and
``include_sql=False`` and returns the natural-language result dictionary. There
is no history or API-key input. ``demo.ontop_callbacks`` exposes the same
callbacks for tests without a listening socket. Use ``close_chat_interface``
before ``lab.cleanup()`` to close the UI and invalidate those callbacks.
"""
from __future__ import annotations

import html
import json
import os
import re
from pathlib import Path

from .natural_language import DEFAULT_MODEL, OntopNaturalLanguageError, ask_ontop_sync


SAMPLES = [
    "אילו סוגי ישויות וקשרים מוגדרים באונטולוגיה של המעבדה?",
    "הצג את העובדים ואת שמותיהם, כולל מנהלי סניפים ונציגי שירות.",
    "הצג את הלקוחות, הסניפים ונציגי השירות המשויכים אליהם.",
    "מהן יתרות הפיקדונות וההלוואות לפי לקוח, תאריך תמונת מצב ומטבע?",
    "כמה אירועי שירות וכמה פניות ייחודיות יש לכל לקוח?",
    "הצג את המוצרים הפיננסיים ואת היתרות שלהם לפי תאריך ומטבע.",
]

CHAT_CSS = """
.gradio-container { font-family: Arial, sans-serif; max-width: 1180px !important; }
.ontop-rtl, .ontop-rtl label, .ontop-rtl p, .ontop-rtl h1,
.ontop-rtl h2, .ontop-rtl h3, .ontop-rtl button,
.ontop-rtl .message, .ontop-rtl .prose {
    direction: rtl; text-align: right;
}
#ontop-question textarea, #ontop-question input,
#ontop-chat .message, #ontop-chat .prose, #ontop-examples input {
    direction: rtl; text-align: right; unicode-bidi: plaintext;
}
.ontop-ltr, .ontop-ltr *, #ontop-model input {
    direction: ltr; text-align: left; unicode-bidi: plaintext;
}
#ontop-status, #ontop-model-status { min-height: 2.5em; }
.ontop-heading { margin: 0 0 0.35em; color: #193b50; }
.ontop-explanation { margin-top: 0.25em; color: #526c7d; line-height: 1.65; }
"""

READY = "מוכן לשאלה. כל שאלה נבדקת בנפרד מול מעבדת Ontop הנוכחית."
NO_KEY = (
    "לא נמצא מפתח OpenAI. עדכנו OPENAI_API_KEY בקובץ .env והריצו מחדש את תאי ההגדרות והממשק. "
    "האונטולוגיה והמיפוי זמינים גם ללא מפתח."
)
OFFLINE = (
    "OFFLINE_SKIPPED — המעבדה במצב לא מקוון (live=False). לא נשלחה בקשת OpenAI ולא נקראו נתונים. "
    "אפשר לעיין באונטולוגיה ובמיפוי. לשאלות על נתונים הפעילו מעבדה חיה לפי שלבי המחברת."
)
NOT_READY = (
    "נקודת הקצה של Ontop עדיין אינה מוכנה. השלימו בהצלחה את שלבי prepare ו־start במחברת, "
    "ואז לחצו על רענון האונטולוגיה והמיפוי או הריצו מחדש את תא הממשק."
)
CLOSED = "המעבדה נסגרה או החלה בניקוי. צרו NotebookLab חדש והריצו את שלבי המחברת לפני פתיחת ממשק חדש."
UI_CLOSED = "ממשק זה נסגר. השתמשו בממשק הנוכחי או פתחו מחדש את הממשק מתוך המחברת."
BUSY = "מכין SPARQL, בודק אותו וקורא את התוצאה דרך Ontop... המתינו לסיום הבקשה."
MODEL_READY = "לחצו על רענון כדי לקרוא את האונטולוגיה ואת מיפוי OBDA של מעבדת המחברת. אין צורך במפתח OpenAI."
STATUS_LABELS = {
    "LIVE_ONTOP_ANSWER": "התקבלה תשובה המבוססת על תוצאה שנקראה מ־Ontop בריצה זו.",
    "LIVE_ONTOP_ROWS_ONLY": "הנתונים נקראו מ־Ontop, אך הניסוח באמצעות המודל לא הושלם. עיינו בשורות שהוחזרו.",
    "CLARIFICATION_REQUIRED": "נדרשת הבהרה. שלחו שאלה חדשה ומלאה עם הפרטים החסרים.",
    "MODEL_EXPLANATION_ONLY": "התקבל הסבר על האונטולוגיה והמיפוי; לא בוצעה שאילתת נתונים.",
    "OFFLINE_SKIPPED": OFFLINE,
}
LIVE_STATUSES = {"LIVE_ONTOP_ANSWER", "LIVE_ONTOP_ROWS_ONLY"}


def _gradio():
    try:
        import gradio as gr
    except ImportError:
        raise RuntimeError(
            "Install ontop_bank_poc/chat_requirements.txt, including Gradio, in the selected notebook kernel."
        ) from None
    return gr


def _allow_loopback_without_proxy():
    """Keep the startup probe local, preserving both existing exclusion lists."""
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


def _lab_status(lab):
    """Read NotebookLab's local lifecycle flags, never probe the endpoint."""
    try:
        state = lab.state
        if not isinstance(state, dict):
            return "LAB_NOT_READY", NOT_READY
        if lab.closed or state.get("closed") or state.get("cleanup_started"):
            return "LAB_CLOSED", CLOSED
        if not lab.live or not state.get("live"):
            return "OFFLINE_SKIPPED", OFFLINE
        if not state.get("endpoint_ready"):
            return "LAB_NOT_READY", NOT_READY
    except Exception:
        return "LAB_NOT_READY", NOT_READY
    return "READY", READY


def create_chat_interface(*, lab, api_key, model=None):
    """Build the UI without starting Gradio, Docker, OpenAI, or Ontop requests."""
    gr = _gradio()
    key = api_key.strip() if isinstance(api_key, str) else ""
    default_model = model.strip() if isinstance(model, str) and model.strip() else DEFAULT_MODEL
    lifecycle = {"closed": False}

    def redact_text(value):
        text = str(value)
        if key:
            text = text.replace(key, "[REDACTED]")
        text = re.sub(r"\bsk-[A-Za-z0-9_-]{8,}\b", "[REDACTED]", text)
        return re.sub(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b", "[REDACTED JWT]", text)

    def redact(value):
        if isinstance(value, str):
            return redact_text(value)
        if isinstance(value, dict):
            return {redact_text(name): redact(item) for name, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [redact(item) for item in value]
        return value if value is None or isinstance(value, (bool, int, float)) else redact_text(value)

    def safe(value):
        return html.escape(redact_text(value))

    def status_html(value):
        return '<div dir="rtl" style="text-align:right;white-space:pre-wrap">' + safe(value) + '</div>'

    def dump(value):
        return json.dumps(redact(value), ensure_ascii=False, indent=2)

    def availability():
        if lifecycle["closed"]:
            return "UI_CLOSED", UI_CLOSED
        code, message = _lab_status(lab)
        if code != "READY":
            return code, message + ("\n" + NO_KEY if not key and code == "OFFLINE_SKIPPED" else "")
        return ("READY", READY) if key else ("NO_API_KEY", NO_KEY)

    def empty_result(code, message):
        return {
            "status": code, "answer_he": message, "sparql": "", "columns": [], "rows": [],
            "sql": "", "warnings": [], "usage": {},
            "evidence": {"query_executed": False, "source": "ui_guard"}, "ui_message_he": message,
        }

    def preflight(question, selected_model, include_sql):
        code, message = availability()
        if code != "READY":
            return empty_result(code, message)
        if not isinstance(question, str) or not question.strip():
            return empty_result("INVALID_REQUEST", "יש למלא שאלה לפני השליחה.")
        if len(question.strip()) > 4000:
            return empty_result("INVALID_REQUEST", "יש לקצר את השאלה ל־4,000 תווים לכל היותר.")
        if not isinstance(selected_model, str) or not selected_model.strip():
            return empty_result("INVALID_REQUEST", "יש למלא את שם מודל OpenAI לפני השליחה.")
        if type(include_sql) is not bool:
            return empty_result("INVALID_REQUEST", "בחרו אם להציג גם את ה־SQL שנוצר ב־Ontop.")
        return None

    def checked_result(result, include_sql):
        if (not isinstance(result, dict) or result.get("status") not in STATUS_LABELS
                or not isinstance(result.get("answer_he"), str)
                or not isinstance(result.get("evidence"), dict)):
            raise ValueError("Invalid Ontop client result")
        if result["status"] in LIVE_STATUSES:
            columns, rows = result.get("columns"), result.get("rows")
            if (result["evidence"].get("query_executed") is not True
                    or not isinstance(result.get("sparql"), str) or not result["sparql"].strip()
                    or not isinstance(columns, list) or any(not isinstance(name, str) for name in columns)
                    or not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows)
                    or not isinstance(result.get("sql", ""), str)):
                raise ValueError("Missing executed-query evidence")
        else:
            # A clarification or schema explanation must not inherit old data.
            result = {**result, "sparql": "", "columns": [], "rows": [], "sql": ""}
        if not include_sql:
            result = {**result, "sql": ""}
        return redact(result)

    def ask_api(question: str, model: str | None = None, include_sql: bool = False) -> dict:
        """Ask one independent question; return actual Ontop evidence or a safe status."""
        selected_model = default_model if model is None else model
        guard = preflight(question, selected_model, include_sql)
        if guard is not None:
            return guard
        try:
            result = ask_ontop_sync(question.strip(), lab=lab, api_key=key,
                                    model=selected_model.strip(), include_sql=include_sql)
            # Cleanup can begin while a model request is in flight. Do not show
            # its late response as a fresh result from a still-open lab.
            code, message = availability()
            if code != "READY":
                return empty_result(code, message)
            return checked_result(result, include_sql)
        except Exception as exc:
            code, state_message = availability()
            if code != "READY":
                return empty_result(code, state_message)
            message = (redact_text(exc) if isinstance(exc, OntopNaturalLanguageError)
                       else "אירעה שגיאה במהלך הבקשה. בדקו שהמעבדה פעילה ונסו שוב.")
            failure = empty_result("REQUEST_FAILED", message)
            if isinstance(exc, OntopNaturalLanguageError):
                attempted = getattr(exc, "sparql", "")
                evidence = getattr(exc, "evidence", None)
                if (isinstance(attempted, str) and attempted.strip() and isinstance(evidence, dict)
                        and evidence.get("query_attempted") is True and evidence.get("query_executed") is False):
                    # The client exposes only validated SPARQL here. An attempted
                    # query is useful diagnostics, but is not a successful read.
                    failure.update(sparql=redact_text(attempted), evidence=redact(evidence))
            return failure

    def shown_history(history):
        messages = []
        for item in history[-40:] if isinstance(history, list) else []:
            if not isinstance(item, dict) or item.get("role") not in {"user", "assistant"}:
                continue
            content = item.get("content")
            # Gradio 6 preprocesses text messages into content-block lists.
            if isinstance(content, list):
                content = "\n".join(part["text"] for part in content if isinstance(part, dict)
                                    and part.get("type") == "text" and isinstance(part.get("text"), str))
            if isinstance(content, str):
                messages.append({"role": item["role"], "content": safe(html.unescape(content)[:24000])})
        return messages

    def display_outputs(question, messages, message, result=None, busy=False):
        available = availability()[0] == "READY" and not busy
        result = result or {}
        columns, rows = result.get("columns", []), result.get("rows", [])
        table = {"headers": columns, "data": [[row.get(name) for name in columns] for row in rows]}
        evidence = {name: result.get(name) for name in ("status", "evidence", "warnings")} if result else None
        return (
            gr.update(value=redact_text(question), interactive=available), list(messages), status_html(message),
            result.get("sparql", ""), table, result.get("sql", ""), dump(evidence) if evidence else "",
            dump(result.get("usage", {})) if result else "",
            gr.update(interactive=available), gr.update(interactive=not busy), gr.update(interactive=available),
            gr.update(interactive=not busy), gr.update(interactive=not busy), gr.update(interactive=not busy),
        )

    def respond(question, history, selected_model, include_sql):
        messages = shown_history(history)
        question = question.strip() if isinstance(question, str) else ""
        guard = preflight(question, selected_model, include_sql)
        if guard is not None:
            yield display_outputs(question, messages, guard["answer_he"], guard)
            return
        messages.append({"role": "user", "content": safe(question)})
        yield display_outputs("", messages, BUSY, busy=True)
        result = ask_api(question, selected_model, include_sql)
        messages.append({"role": "assistant", "content": safe(result["answer_he"])})
        state = result.get("ui_message_he") or STATUS_LABELS.get(result["status"], "הבקשה הסתיימה.")
        warnings = result.get("warnings")
        if isinstance(warnings, list) and warnings:
            state += "\n" + "\n".join(str(item) for item in warnings)
        yield display_outputs("", messages, result["status"] + " — " + state, result)

    def clear_chat():
        code, message = availability()
        return display_outputs("", [], code + " — " + message)

    def refresh_model():
        """Read exactly this lab's ontology/mapping, including in offline mode."""
        code, message = availability()
        ontology, mapping = "", ""
        if code in {"LAB_CLOSED", "UI_CLOSED"}:
            model_message = message
        else:
            try:
                ontology, mapping = lab.ontology, lab.mapping
                if not isinstance(ontology, str) or not isinstance(mapping, str):
                    raise TypeError("Expected text ontology and mapping")
                model_message = "האונטולוגיה והמיפוי נקראו מאובייקט המעבדה הנוכחי. לא בוצעה קריאת OpenAI או שאילתת נתונים."
                if code == "OFFLINE_SKIPPED":
                    model_message += "\nמצב לא מקוון: הטקסט מתאר את המודל; הוא אינו תוצאת נתונים חיים."
            except Exception:
                ontology, mapping = "", ""
                model_message = "קריאת האונטולוגיה והמיפוי נכשלה. בדקו את אובייקט המעבדה במחברת."
        available = code == "READY"
        return (status_html(model_message), redact_text(ontology), redact_text(mapping),
                status_html(code + " — " + message), gr.update(interactive=available),
                gr.update(interactive=available), gr.update(interactive=available))

    def mark_closed():
        lifecycle["closed"] = True

    initial_code, initial_message = availability()
    available = initial_code == "READY"
    with gr.Blocks(title="Ontop — שאלות בעברית על הגרף הווירטואלי", analytics_enabled=False, fill_width=True) as demo:
        gr.HTML('<h1 class="ontop-heading" dir="rtl">שאלות בעברית על הגרף הווירטואלי ב־Ontop</h1>'
                '<p class="ontop-explanation" dir="rtl">OpenAI מנסח SPARQL שנבדק לפני הביצוע; '
                'Ontop קורא את נתוני המעבדה דרך Doris. נתוני התרגיל סינתטיים.</p>'
                '<p class="ontop-explanation" dir="rtl">כל שאלה עצמאית. השיחה נשמרת בתצוגה בלבד; '
                'כללו בשאלה את כל הפרטים הדרושים, כולל תאריך ומטבע כשמדובר ביתרות.</p>', elem_classes="ontop-rtl")
        state = gr.HTML(status_html(initial_code + " — " + initial_message), elem_id="ontop-status", elem_classes="ontop-rtl")
        with gr.Tabs(elem_classes="ontop-rtl"):
            with gr.Tab("שיחה בעברית"):
                model_box = gr.Textbox(value=redact_text(default_model), label="מודל OpenAI", max_lines=1,
                                      elem_id="ontop-model", elem_classes="ontop-ltr")
                chat = gr.Chatbot(value=[], label="השיחה", rtl=True, height=400, render_markdown=False,
                                  sanitize_html=True, buttons=["copy"], allow_tags=False, allow_file_downloads=False,
                                  elem_id="ontop-chat", elem_classes="ontop-rtl")
                examples = gr.Dropdown(choices=SAMPLES, value=None, label="שאלות לדוגמה", interactive=available,
                                       elem_id="ontop-examples", elem_classes="ontop-rtl")
                question = gr.Textbox(label="השאלה שלכם", placeholder="כתבו שאלה מלאה על המודל או על נתוני המעבדה...",
                                      lines=2, max_lines=6, rtl=True, text_align="right", interactive=available,
                                      elem_id="ontop-question", elem_classes="ontop-rtl")
                include_sql = gr.Checkbox(value=False, label="הצגת SQL שנוצר בפועל ב־Ontop (קריאת reformulate נוספת)",
                                          elem_id="ontop-include-sql", elem_classes="ontop-rtl")
                with gr.Row():
                    ask = gr.Button("שאל את Ontop", variant="primary", interactive=available, elem_id="ontop-ask")
                    clear = gr.Button("ניקוי השיחה והפרטים", elem_id="ontop-clear")
            with gr.Tab("תוצאות ופרטי הריצה"):
                gr.HTML('<p dir="rtl">כאן מוצגים פרטי השאלה האחרונה. שורות מוצגות רק לאחר ביצוע שאילתה ב־Ontop; '
                        'תשובת הסבר או בקשת הבהרה אינה תוצאת נתונים.</p>')
                sparql = gr.Code(value="", language=None, label="SPARQL שנוצר ונבדק — מצב הביצוע מפורט בראיות", interactive=False,
                                 elem_id="ontop-sparql", elem_classes="ontop-ltr")
                rows = gr.Dataframe(value={"headers": [], "data": []}, headers=[], row_count=0, column_count=0,
                                    datatype="str", type="array", interactive=False, wrap=True,
                                    label="השורות שהוחזרו מ־Ontop", elem_id="ontop-rows", elem_classes="ontop-ltr")
                sql = gr.Code(value="", language="sql", label="SQL שהוחזר מ־Ontop, כאשר התבקש", interactive=False,
                              elem_id="ontop-sql", elem_classes="ontop-ltr")
                evidence = gr.Code(value="", language="json", label="סטטוס, ראיות ביצוע ואזהרות", interactive=False,
                                   elem_id="ontop-evidence", elem_classes="ontop-ltr")
                usage = gr.Code(value="", language="json", label="שימוש בטוקנים כפי שדווח על ידי OpenAI", interactive=False,
                                elem_id="ontop-usage", elem_classes="ontop-ltr")
            with gr.Tab("האונטולוגיה והמיפוי"):
                gr.HTML('<p dir="rtl">טקסט האונטולוגיה ומיפוי OBDA מתוך מעבדת המחברת הנוכחית. '
                        'העיון זמין ללא מפתח OpenAI וגם במצב לא מקוון.</p>')
                refresh = gr.Button("רענון האונטולוגיה והמיפוי", variant="primary", elem_id="ontop-model-refresh")
                model_state = gr.HTML(status_html(MODEL_READY), elem_id="ontop-model-status", elem_classes="ontop-rtl")
                ontology = gr.Code(value="", language=None, label="האונטולוגיה — Turtle", interactive=False,
                                   elem_id="ontop-ontology", elem_classes="ontop-ltr")
                mapping = gr.Code(value="", language=None, label="המיפוי — OBDA", interactive=False,
                                  elem_id="ontop-mapping", elem_classes="ontop-ltr")
        outputs = [question, chat, state, sparql, rows, sql, evidence, usage,
                   ask, model_box, examples, include_sql, clear, refresh]
        gr.on(triggers=[ask.click, question.submit], fn=respond,
              inputs=[question, chat, model_box, include_sql], outputs=outputs,
              concurrency_limit=1, concurrency_id="ontop-lab", trigger_mode="once", api_visibility="private")
        model_outputs = [model_state, ontology, mapping, state, question, ask, examples]
        refresh.click(fn=refresh_model, outputs=model_outputs, concurrency_limit=1,
                      concurrency_id="ontop-lab", trigger_mode="once", api_visibility="private")
        clear.click(fn=clear_chat, outputs=outputs, concurrency_limit=1, concurrency_id="ontop-lab",
                    trigger_mode="once", api_visibility="private")
        examples.change(fn=lambda selected: selected if selected in SAMPLES else "", inputs=examples, outputs=question,
                        queue=False, api_visibility="private")
        gr.api(fn=ask_api, api_name="ask", api_visibility="undocumented", concurrency_limit=1,
               concurrency_id="ontop-lab", api_description="Ask one independent question about the current local Ontop lab.")
    demo.ontop_callbacks = {"respond": respond, "ask": ask_api, "refresh_model": refresh_model,
                            "clear": clear_chat, "close": mark_closed}
    return demo


def close_chat_interface(demo):
    """Invalidate callbacks and close this UI; leave lab cleanup to the notebook."""
    if demo is None:
        return
    callbacks = getattr(demo, "ontop_callbacks", {})
    mark_closed = callbacks.get("close") if isinstance(callbacks, dict) else None
    if callable(mark_closed):
        mark_closed()
    demo.close()


def launch_chat_interface(*, lab, api_key, model=None, previous=None, inline=True):
    """Replace the previous UI and return a loopback-only, nonblocking Blocks."""
    close_chat_interface(previous)
    if _lab_status(lab)[0] == "LAB_CLOSED":
        raise RuntimeError(CLOSED)
    _allow_loopback_without_proxy()
    gr = _gradio()
    demo = create_chat_interface(lab=lab, api_key=api_key, model=model)
    demo.queue(default_concurrency_limit=1, max_size=8, api_open=False)
    try:
        demo.launch(server_name="127.0.0.1", server_port=None, share=False, inline=bool(inline),
                    inbrowser=False, prevent_thread_lock=True, show_error=False, quiet=True,
                    css=CHAT_CSS, theme=gr.themes.Default(font=["Arial", "sans-serif"],
                                                       font_mono=["Consolas", "monospace"]),
                    footer_links=[], run_history=False, enable_monitoring=False, ssr_mode=False, mcp_server=False,
                    blocked_paths=[str(Path(__file__).resolve().parents[2])])
    except Exception:
        close_chat_interface(demo)
        raise
    print("Gradio Ontop chat:", demo.local_url)
    return demo
