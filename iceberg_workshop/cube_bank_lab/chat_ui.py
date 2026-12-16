"""Gradio UI with authenticated, server-owned identity and per-session display.

No token, password or API key is placed in component defaults or gr.State.
Each question is independent; Cube enforces policies on every tool request.
"""
from __future__ import annotations

import html
import json
from pathlib import Path

from cube_stack.chat_ui import CHAT_CSS, _allow_loopback_without_proxy, _gradio
from cube_stack.natural_language import DEFAULT_MODEL, NaturalLanguageError, _redact
from .auth import DemoAuthIssuer
from .natural_language import BankMcpError, ask_bank_sync, get_bank_catalog_sync

SAMPLES = [
    "אילו מגשי נתונים ומדדים זמינים לי?",
    "הצג את הלקוחות הזמינים לי ואת הסניף של כל לקוח.",
    "הצג יתרות פיקדונות והלוואות לכל לקוח בתאריך ובמטבע שבנתוני הדוגמה.",
    "הצג אירועי שירות לפי לקוח ונציג שירות, ואת מספר הפניות הייחודיות.",
    "הצג את תמונת לקוח 360 הזמינה לי, והוסף את ה־SQL שנוצר.",
]
NO_KEY = "לא נמצא מפתח OpenAI. הקטלוג זמין; לשיחה עדכנו .env והריצו מחדש את תא ההגדרות והממשק."


def _request_session(issuer, request):
    if issuer.restricted:
        username = getattr(request, "username", None)
        if not isinstance(username, str) or not username:
            raise PermissionError("נדרשת התחברות מחדש עם משתמש הדוגמה.")
        return issuer.session_for(username)
    return issuer.session_for()


def create_chat_interface(*, issuer, api_key, model=None):
    if not isinstance(issuer, DemoAuthIssuer):
        raise TypeError("Pass lab.auth as the server-owned demo issuer.")
    gr = _gradio()
    key = api_key.strip() if isinstance(api_key, str) else ""
    has_key = bool(key)

    def safe(value):
        return html.escape(_redact(str(value), key))

    def status(value):
        return '<div dir="rtl" style="text-align:right;white-space:pre-wrap">' + safe(value) + '</div>'

    def dump(value):
        return _redact(json.dumps(value, ensure_ascii=False, indent=2, default=str), key)

    def shown_history(history):
        output = []
        for item in history[-30:] if isinstance(history, list) else []:
            if not isinstance(item, dict) or item.get("role") not in {"user", "assistant"}:
                continue
            value = item.get("content")
            if isinstance(value, list):
                value = "\n".join(p.get("text", "") for p in value if isinstance(p, dict) and p.get("type") == "text")
            if isinstance(value, str):
                output.append({"role": item["role"], "content": safe(html.unescape(value)[:20000])})
        return output

    def ready(request):
        try:
            current = _request_session(issuer, request)
            text = "זהות מאומתת: " + current.principal
            if current.branch_id:
                text += " | סניף: " + current.branch_id
            if not has_key:
                text += "\n" + NO_KEY
            return ([], "", status(text), "", "", "", "", "", "", current.principal)
        except Exception as exc:
            return ([], "", status(exc), "", "", "", "", "", "", "")
    ready.__annotations__["request"] = gr.Request

    def respond(question, history, selected_model, owner, request):
        messages = []
        current = None
        try:
            current = _request_session(issuer, request)
            messages = shown_history(history) if owner == current.principal else []
            text = question.strip() if isinstance(question, str) else ""
            if not has_key:
                return (text, messages, status(NO_KEY), "", "", "", "", current.principal)
            if not text or len(text) > 4000:
                return (text, messages, status("יש לכתוב שאלה באורך 1–4,000 תווים."), "", "", "", "", current.principal)
            messages.append({"role": "user", "content": safe(text)})
            result = ask_bank_sync(text, config=current, api_key=key, model=selected_model)
            messages.append({"role": "assistant", "content": safe(result["answer_he"])})
            queries, sql = [], []
            for call in result.get("tool_trace", []):
                if not isinstance(call, dict) or call.get("is_error"):
                    continue
                data = call.get("result", {})
                if call.get("name") in {"query_metrics", "explain_query"} and isinstance(data.get("query"), dict):
                    queries.append({"product": data.get("product"), "query": data["query"]})
                if call.get("name") == "explain_query" and isinstance(data.get("sql"), str):
                    sql.append({"product": data.get("product"), "sql": data["sql"], "parameters": data.get("parameters")})
            usage = {"usage": result.get("usage", {}), "llm_requests": result.get("llm_requests", 0)}
            return ("", messages, status("הבקשה הסתיימה עבור " + current.principal + "; הנתונים כפופים להרשאות הזהות."),
                    dump(queries), dump(sql), dump(result), dump(usage), current.principal)
        except Exception as exc:
            diagnostics = getattr(exc, "diagnostics", None) if isinstance(exc, BankMcpError) else None
            if (current is not None and isinstance(diagnostics, dict)
                    and diagnostics.get("status") == "INCOMPLETE_MCP_ANSWER"
                    and diagnostics.get("identity") == current.public_context()):
                # Only this failed request's authenticated, sanitized evidence may be shown.
                diagnostics = _redact({name: diagnostics.get(name) for name in (
                    "status", "identity", "usage", "llm_requests", "tool_trace", "model", "mcp_transport"
                )}, current.token)
                message = _redact(str(exc), current.token)
                messages.append({"role": "assistant", "content": "הבקשה לא הושלמה.\n" + safe(message)
                                 + '\nאפשר לפתוח את הלשונית "קטלוג מגשי הנתונים" וללחוץ על "רענון הקטלוג" '
                                 + "כדי לראות את המוצרים והמדדים הזמינים ללא בקשת OpenAI."})
                usage = {"usage": diagnostics.get("usage", {}), "llm_requests": diagnostics.get("llm_requests", 0)}
                return ("", messages, status("הבקשה לא הושלמה עבור " + current.principal
                        + "; פרטי הניסיון וצריכת הטוקנים זמינים בפרטי הבקשה."),
                        "", "", dump(diagnostics), dump(usage), current.principal)
            # An unknown exception or evidence from another session is not safe UI text.
            known_message = isinstance(exc, NaturalLanguageError) or (current is None and isinstance(exc, PermissionError))
            message = (str(exc) if diagnostics is None and known_message
                       else "אירעה שגיאה במהלך הבקשה. אפשר לרענן את הקטלוג ולנסות שוב.")
            if current is not None:
                message = _redact(message, current.token)
            messages.append({"role": "assistant", "content": "הבקשה לא הושלמה.\n" + safe(message)})
            return ("", messages, status("הבקשה נכשלה; לא הוצגה תוצאה שמורה ממשתמש אחר."), "", "", "", "", "")
    respond.__annotations__["request"] = gr.Request

    def refresh_catalog(owner, history, request):
        try:
            current = _request_session(issuer, request)
            messages = shown_history(history) if owner == current.principal else []
            result = get_bank_catalog_sync(config=current)
            sections = []
            for item in result["models"]:
                cube = item.get("cube", {})
                rows = []
                for label, kind in (("מדד", "measures"), ("ממד", "dimensions")):
                    for member in item.get(kind, []):
                        rows.append("<tr><td>" + safe(label) + '</td><td dir="ltr">' + safe(member.get("name", ""))
                                    + "</td><td>" + safe(member.get("title", "")) + "</td><td>"
                                    + safe(member.get("description", "")) + "</td></tr>")
                sections.append('<h3 dir="rtl">' + safe(cube.get("title") or cube.get("name", "")) + '</h3>'
                                '<table class="cube-catalog-table"><thead><tr><th>סוג</th><th>מזהה</th><th>שם</th><th>תיאור</th></tr></thead><tbody>'
                                + "".join(rows) + "</tbody></table>")
            return status("קטלוג מורשה עבור " + current.principal + " — ללא בקשת OpenAI."), "".join(sections), dump(result), messages, current.principal
        except Exception as exc:
            return status("רענון הקטלוג נכשל: " + str(exc)), "", "", [], ""
    refresh_catalog.__annotations__["request"] = gr.Request

    with gr.Blocks(title="מגשי נתונים בנקאיים — Cube MCP", analytics_enabled=False, fill_width=True) as demo:
        owner = gr.State(value="")  # Principal name only, server-side; no credentials.
        gr.HTML('<h1 dir="rtl">שאלות בעברית על מגשי נתונים בנקאיים</h1>'
                '<p dir="rtl">נתונים סינתטיים בלבד. כל שאלה עצמאית; הנתונים נבדקים בכל קריאה לפי הזהות המאומתת.</p>', elem_classes="cube-rtl")
        if issuer.restricted:
            gr.HTML('<p dir="rtl"><a href="/logout">התנתקות והחלפת משתמש</a></p>', elem_classes="cube-rtl")
        state = gr.HTML(status(NO_KEY if not has_key else "מוכן לשאלה."), elem_classes="cube-rtl")
        with gr.Tabs(elem_classes="cube-rtl"):
            with gr.Tab("שיחה"):
                model_box = gr.Textbox(value=_redact(model or DEFAULT_MODEL, key), label="מודל OpenAI", elem_classes="cube-ltr")
                chat = gr.Chatbot(value=[], rtl=True, height=400, render_markdown=False, sanitize_html=True,
                                  buttons=["copy"], allow_tags=False, allow_file_downloads=False, elem_classes="cube-rtl")
                examples = gr.Dropdown(choices=SAMPLES, value=None, label="שאלות לדוגמה", interactive=has_key, elem_classes="cube-rtl")
                question = gr.Textbox(label="השאלה שלכם", rtl=True, text_align="right", lines=2, interactive=has_key, elem_classes="cube-rtl")
                with gr.Row():
                    ask = gr.Button("שליחה", variant="primary", interactive=has_key)
                    clear = gr.Button("ניקוי השיחה")
                with gr.Accordion("פרטי הבקשה: שאילתות, SQL, קריאות MCP וטוקנים", open=False):
                    query_box = gr.Code(value="", language="json", interactive=False, label="שאילתות סמנטיות", elem_classes="cube-ltr")
                    sql_box = gr.Code(value="", language="json", interactive=False, label="SQL ופרמטרים שהוחזרו מ־explain_query", elem_classes="cube-ltr")
                    trace_box = gr.Code(value="", language="json", interactive=False, label="ראיות וקריאות MCP", elem_classes="cube-ltr")
                    usage_box = gr.Code(value="", language="json", interactive=False, label="שימוש בטוקנים", elem_classes="cube-ltr")
            with gr.Tab("קטלוג מגשי הנתונים"):
                gr.HTML('<p dir="rtl">הקטלוג נקרא דרך MCP לפי זהות המשתמש, גם ללא מפתח OpenAI. לא מוצגת רשימת ערכי לקוחות או סניפים.</p>')
                refresh = gr.Button("רענון הקטלוג", variant="primary")
                catalog_state = gr.HTML("", elem_classes="cube-rtl")
                catalog = gr.HTML("", elem_classes="cube-rtl")
                catalog_raw = gr.Code(value="", language="json", interactive=False, label="קריאות קטלוג", elem_classes="cube-ltr")
        gr.on(triggers=[ask.click, question.submit], fn=respond,
              inputs=[question, chat, model_box, owner], outputs=[question, chat, state, query_box, sql_box, trace_box, usage_box, owner],
              concurrency_limit=4, trigger_mode="once", api_name="ask_bank", api_visibility="private")
        refresh.click(fn=refresh_catalog, inputs=[owner, chat], outputs=[catalog_state, catalog, catalog_raw, chat, owner],
                      concurrency_limit=4, trigger_mode="once", api_name="bank_catalog", api_visibility="private")
        demo.load(fn=ready, outputs=[chat, question, state, query_box, sql_box, trace_box, usage_box, catalog, catalog_raw, owner],
                  api_visibility="private")
        clear.click(fn=ready, outputs=[chat, question, state, query_box, sql_box, trace_box, usage_box, catalog, catalog_raw, owner],
                    queue=False, api_visibility="private")
        examples.change(lambda value: value or "", inputs=examples, outputs=question, queue=False, api_visibility="private")
    return demo


def launch_chat_interface(*, issuer, api_key, model=None, previous=None, inline=True):
    if previous is not None:
        previous.close()
    _allow_loopback_without_proxy()
    gr = _gradio()
    demo = create_chat_interface(issuer=issuer, api_key=api_key, model=model)
    demo.queue(default_concurrency_limit=4, max_size=12)
    try:
        demo.launch(server_name="127.0.0.1", server_port=None, share=False, inline=bool(inline),
                    inbrowser=False, prevent_thread_lock=True, show_error=False, quiet=True,
                    auth=issuer.authenticate if issuer.restricted else None,
                    auth_message="התחברו עם משתמש הדוגמה והסיסמה שהודפסו במחברת." if issuer.restricted else None,
                    css=CHAT_CSS, theme=gr.themes.Default(font=["Arial", "sans-serif"]),
                    footer_links=[], run_history=False, enable_monitoring=False, ssr_mode=False, mcp_server=False,
                    blocked_paths=[str(Path(__file__).resolve().parents[2])])
    except Exception:
        demo.close()
        raise
    print("Gradio bank chat:", demo.local_url)
    return demo
