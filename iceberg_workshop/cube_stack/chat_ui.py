"""Local Gradio chat and live semantic catalog for the Cube MCP notebook.

Import and construction do not call OpenAI, MCP, or Cube. The API key stays in
server-side callback closures, never in a component default or gr.State. Chat
history is for display only; each backend question is independent.
"""
from __future__ import annotations

import html
import json
import os
import re
from pathlib import Path

from .natural_language import DEFAULT_MODEL, ask_cube_sync, get_cube_catalog_sync

SAMPLES = [
    "כמה אירועים תקינים וכמה פניות ייחודיות יש בנתונים?",
    "הצג את מספר האירועים ואת מספר הפניות הייחודיות לפי עדיפות בעת האירוע.",
    "כמה פניות ייחודיות מופיעות באירועים בעדיפות גבוהה?",
    "מה ההבדל בין מספר אירועים למספר פניות ייחודיות?",
    "האם אפשר לדעת כמה פניות פתוחות כרגע מתוך המודל הזה?",
]

CHAT_CSS = """
.gradio-container { font-family: Arial, sans-serif; max-width: 1150px !important; }
.cube-rtl, .cube-rtl label, .cube-rtl p, .cube-rtl h1,
.cube-rtl h2, .cube-rtl h3, .cube-rtl button,
.cube-rtl .message, .cube-rtl .prose, .cube-rtl .prose p {
    direction: rtl; text-align: right;
}
#cube-question textarea, #cube-question input,
#cube-chat .message, #cube-chat .prose {
    direction: rtl; text-align: right; unicode-bidi: plaintext;
}
#cube-examples input { direction: rtl; text-align: right; }
#cube-model input, .cube-ltr, .cube-ltr * {
    direction: ltr; text-align: left;
}
#cube-status, #cube-catalog-status { min-height: 2.5em; }
.cube-heading { margin: 0 0 0.35em; color: #193b50; }
.cube-explanation { margin-top: 0.25em; color: #526c7d; line-height: 1.65; }
.cube-catalog-scroll { overflow-x: auto; }
.cube-catalog-table { border-collapse: collapse; width: 100%; direction: rtl; }
.cube-catalog-table th, .cube-catalog-table td {
    border: 1px solid #b8cbd3; padding: 0.65em; text-align: right;
    vertical-align: top; white-space: pre-wrap;
}
.cube-catalog-table th { background: #e8f2f3; color: #193b50; }
.cube-catalog-table .cube-member-id, .cube-catalog-table .cube-member-type {
    direction: ltr; text-align: left; unicode-bidi: isolate;
    font-family: Consolas, monospace; overflow-wrap: anywhere;
}
"""

READY = "מוכן לשאלה. כל שאלה נבדקת בנפרד מול נתוני המעבדה."
NO_KEY = "לא נמצא מפתח OpenAI. עדכנו את קובץ .env והריצו מחדש את תאי ההגדרות והממשק. הקטלוג זמין גם ללא מפתח."
BUSY = "בודק את המודל ושואל את Cube דרך MCP... המתינו לסיום הבקשה."
CATALOG_READY = "לחצו על רענון כדי לקרוא את המדדים והממדים הזמינים לשאלות במעבדה. אין צורך במפתח OpenAI."
STATUS_LABELS = {
    "LIVE_MCP_ANSWER": "התקבלה תשובה עם נתונים שנקראו דרך MCP.",
    "MODEL_EXPLANATION_ONLY": "התקבל הסבר על המודל העסקי או על הגדרות התרגיל.",
    "CLARIFICATION_REQUIRED": "נדרשת הבהרה; כללו אותה בשאלה הבאה.",
    "INSUFFICIENT_EVIDENCE": "אין תוצאת נתונים מספקת לאישור תשובה מספרית.",
}


def _gradio():
    try:
        import gradio as gr
    except ImportError:
        raise RuntimeError(
            "Install cube_stack/requirements.txt, including Gradio, in the selected notebook kernel."
        ) from None
    return gr


def _allow_loopback_without_proxy():
    """Keep Gradio's startup probe local while preserving other proxy settings."""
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


def create_chat_interface(*, cube_url, api_key, model=None):
    """Construct Blocks offline; requests begin only on chat or catalog actions."""
    gr = _gradio()
    key = api_key.strip() if isinstance(api_key, str) else ""
    has_key = bool(key)

    def redact_text(value):
        text = str(value)
        if key:
            text = text.replace(key, "[REDACTED]")
        text = re.sub(r"\bsk-[A-Za-z0-9_-]{8,}\b", "[REDACTED]", text)
        return re.sub(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b",
                      "[REDACTED JWT]", text)

    def display_text(value):
        # Escape even with Markdown disabled: otherwise allowed HTML could render.
        return html.escape(redact_text(value))

    def status_html(value):
        return ('<div dir="rtl" style="text-align:right;white-space:pre-wrap">'
                + display_text(value) + '</div>')

    def json_text(value):
        return redact_text(json.dumps(value, ensure_ascii=False, indent=2, default=str))

    def display_history(history):
        messages = []
        if isinstance(history, list):
            for item in history[-40:]:
                if not isinstance(item, dict) or item.get("role") not in {"user", "assistant"}:
                    continue
                content = item.get("content")
                # Gradio 6 turns text into content blocks during preprocessing.
                if isinstance(content, list):
                    content = "\n".join(part["text"] for part in content if isinstance(part, dict)
                                        and part.get("type") == "text" and isinstance(part.get("text"), str))
                if isinstance(content, str):
                    messages.append({"role": item["role"],
                                     "content": display_text(html.unescape(content)[:24000])})
        return messages

    def trace_outputs(result):
        trace = result.get("tool_trace", [])
        queries, statements, parameters, seen_queries, seen_sql = [], [], [], set(), set()
        for call in trace if isinstance(trace, list) else []:
            if not isinstance(call, dict) or call.get("is_error"):
                continue
            data = call.get("result")
            if not isinstance(data, dict) or call.get("name") not in {"query_metrics", "explain_query"}:
                continue
            # Display returned evidence, not an unvalidated model tool argument.
            query = data.get("query")
            if isinstance(query, dict):
                signature = json.dumps(query, sort_keys=True, ensure_ascii=False, default=str)
                if signature not in seen_queries:
                    queries.append(query)
                    seen_queries.add(signature)
            statement = data.get("sql")
            if call.get("name") == "explain_query" and isinstance(statement, str) and statement.strip():
                bound = data.get("parameters")
                signature = json.dumps([statement, bound], ensure_ascii=False, default=str)
                if signature not in seen_sql:
                    number = len(statements) + 1
                    statements.append(f"-- explain_query {number}\n{statement}")
                    parameters.append({"explain_query": number, "parameters": bound})
                    seen_sql.add(signature)
        usage = result.get("usage")
        usage = usage if isinstance(usage, dict) else {}
        counters = [f"{label}: {usage.get(name, 0)}" for label, name in (
            ("קלט", "input_tokens"), ("פלט", "output_tokens"), ("סה״כ", "total_tokens"))]
        usage_text = "טוקנים — " + " | ".join(counters) + f" | בקשות API: {result.get('llm_requests', 0)}"
        if not statements:
            usage_text += "\nלא הוחזר SQL בקריאה זו. אפשר לבקש בשאלה גם להציג את ה־SQL."
        evidence = {"status": result.get("status"), "model": result.get("model"),
                    "query_evidence_available": result.get("query_evidence_available"),
                    "usage": usage, "llm_requests": result.get("llm_requests"), "tool_trace": trace}
        return (json_text(queries) if queries else "", redact_text("\n\n".join(statements)),
                json_text(parameters) if parameters else "", json_text(evidence), status_html(usage_text))

    def respond(question, history, selected_model):
        """Yield progress before invoking the independent-question MCP client."""
        messages = display_history(history)
        question = question.strip() if isinstance(question, str) else ""
        selected_model = selected_model.strip() if isinstance(selected_model, str) else ""

        def output(text, state, query="", sql="", parameters="", evidence="", usage="", busy=False):
            available = has_key and not busy
            return (gr.update(value=redact_text(text), interactive=available), list(messages),
                    status_html(state), query, sql, parameters, evidence, usage,
                    gr.update(interactive=available), gr.update(interactive=not busy),
                    gr.update(interactive=available), gr.update(interactive=not busy),
                    gr.update(interactive=not busy))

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
            result = ask_cube_sync(question, cube_url=cube_url, api_key=key, model=selected_model)
            if not isinstance(result, dict) or not isinstance(result.get("answer_he"), str):
                raise RuntimeError("לא התקבלה תשובה תקינה מהלקוח.")
            messages.append({"role": "assistant", "content": display_text(result["answer_he"])})
            query, sql, parameters, evidence, usage = trace_outputs(result)
            state = STATUS_LABELS.get(result.get("status"), "הבקשה הסתיימה; עיינו בפרטי הקריאות.")
            yield output("", state, query, sql, parameters, evidence, usage)
        except Exception as exc:
            messages.append({"role": "assistant", "content": "הבקשה לא הושלמה.\n" + display_text(exc)})
            yield output("", "הבקשה לא הושלמה. בדקו את ההודעה בצ׳אט ונסו שוב.")

    def catalog_html(model_data):
        cube = model_data.get("cube")
        if not isinstance(cube, dict) or not isinstance(cube.get("name"), str):
            raise RuntimeError("הקטלוג שהתקבל אינו מכיל תיאור תקין של המודל.")
        rows = [["מודל", cube["name"], cube.get("title", ""), cube.get("description", ""), ""]]
        for category, member_key in (("מדד", "measures"), ("ממד", "dimensions")):
            members = model_data.get(member_key)
            if not isinstance(members, list) or any(not isinstance(member, dict) for member in members):
                raise RuntimeError("הקטלוג שהתקבל אינו מכיל רשימת מדדים וממדים תקינה.")
            for member in members:
                rows.append([category, member.get("name", ""), member.get("title") or member.get("shortTitle", ""),
                             member.get("description", ""), member.get("type", "")])
        headers = "".join(f'<th scope="col">{display_text(label)}</th>' for label in
                          ("קטגוריה", "מזהה", "שם עסקי", "תיאור", "טיפוס"))
        body = []
        for row in rows:
            cells = []
            for index, value in enumerate(row):
                css = ' class="cube-member-id" dir="ltr"' if index == 1 else (
                    ' class="cube-member-type" dir="ltr"' if index == 4 else '')
                cells.append(f"<td{css}>{display_text(value)}</td>")
            body.append("<tr>" + "".join(cells) + "</tr>")
        title = cube.get("title") or cube["name"]
        grain = model_data.get("grain_note", "")
        return (f'<h3 dir="rtl">{display_text(title)}</h3>'
                f'<p dir="rtl">{display_text(grain)}</p>'
                '<div class="cube-catalog-scroll"><table class="cube-catalog-table">'
                '<thead><tr>' + headers + '</tr></thead><tbody>' + "".join(body) + '</tbody></table></div>')

    def refresh_catalog():
        """Read live metadata through MCP without a model or an API key."""
        def output(state, table="", raw="", busy=False):
            available = has_key and not busy
            return (status_html(state), table, raw,
                    gr.update(interactive=not busy), gr.update(interactive=available),
                    gr.update(interactive=not busy), gr.update(interactive=available),
                    gr.update(interactive=not busy), gr.update(interactive=available))

        # Clear the previous result immediately: a failed refresh must not look live.
        yield output("קורא את קטלוג המדדים מ־Cube דרך MCP...", busy=True)
        try:
            result = get_cube_catalog_sync(cube_url=cube_url)
            if (not isinstance(result, dict) or result.get("status") != "LIVE_MCP_CATALOG"
                    or not isinstance(result.get("model"), dict)):
                raise RuntimeError("לא התקבל קטלוג חי תקין מ־Cube דרך MCP.")
            table = catalog_html(result["model"])
            yield output("המידע נטען מ־Cube דרך MCP, ללא קריאה ל־OpenAI.", table, json_text(result))
        except Exception as exc:
            yield output("קריאת הקטלוג נכשלה. בדקו ש־Cube זמין ונסו לרענן.\n" + str(exc))

    with gr.Blocks(title="Cube MCP — שאלות וקטלוג מדדים", analytics_enabled=False, fill_width=True) as demo:
        gr.HTML('<h1 class="cube-heading" dir="rtl">שאלות בעברית וקטלוג המדדים ב־Cube</h1>'
                '<p class="cube-explanation" dir="rtl">כל שאלה נשלחת בנפרד. '
                'ההודעות הקודמות נשמרות בתצוגה בלבד.</p>', elem_classes="cube-rtl")
        with gr.Tabs(elem_classes="cube-rtl"):
            with gr.Tab("שיחה", elem_id="cube-chat-tab"):
                model_box = gr.Textbox(value=redact_text(model or DEFAULT_MODEL), label="מודל OpenAI",
                                       max_lines=1, elem_id="cube-model", elem_classes="cube-rtl")
                chat = gr.Chatbot(value=[], label="השיחה", rtl=True, height=410,
                                  render_markdown=False, sanitize_html=True, buttons=["copy"],
                                  allow_tags=False, allow_file_downloads=False,
                                  elem_id="cube-chat", elem_classes="cube-rtl")
                examples = gr.Dropdown(choices=SAMPLES, label="שאלות לדוגמה", value=None,
                                       interactive=has_key, elem_id="cube-examples", elem_classes="cube-rtl")
                question = gr.Textbox(label="השאלה שלכם", placeholder="כתבו שאלה מלאה על נתוני התרגיל...",
                                      lines=1, max_lines=6, rtl=True, text_align="right", interactive=has_key,
                                      elem_id="cube-question", elem_classes="cube-rtl")
                with gr.Row(elem_classes="cube-rtl"):
                    ask = gr.Button("שאל את Cube", variant="primary", interactive=has_key, elem_id="cube-ask")
                    clear = gr.Button("ניקוי התצוגה", elem_id="cube-clear")
                status = gr.HTML(status_html(READY if has_key else NO_KEY),
                                 elem_id="cube-status", elem_classes="cube-rtl")
                with gr.Accordion("פרטי השאילתה האחרונה: מודל סמנטי, SQL, כלי MCP וטוקנים",
                                  open=False, elem_classes="cube-rtl"):
                    usage = gr.HTML("", elem_classes="cube-rtl")
                    semantic = gr.Code(value="", language="json", label="השאילתה הסמנטית שהועברה ל־Cube",
                                       interactive=False, elem_id="cube-semantic-query", elem_classes="cube-ltr")
                    gr.HTML('<p dir="rtl">SQL מוצג רק אם כלי explain_query החזיר אותו. '
                            'הוא נוצר ב־Cube, ואינו לבדו הוכחה שהתקבלו נתונים.</p>', elem_classes="cube-rtl")
                    sql = gr.Code(value="", language="sql", label="SQL שנוצר ב־Cube",
                                  interactive=False, elem_id="cube-sql", elem_classes="cube-ltr")
                    parameters = gr.Code(value="", language="json", label="פרמטרים ל־SQL",
                                         interactive=False, elem_id="cube-sql-parameters", elem_classes="cube-ltr")
                    evidence = gr.Code(value="", language="json", label="קריאות MCP ותוצאות הנתונים",
                                       interactive=False, elem_id="cube-evidence", elem_classes="cube-ltr")
            with gr.Tab("קטלוג המדדים", elem_id="cube-catalog-tab"):
                gr.HTML('<p dir="rtl">המדדים והממדים הזמינים לשאלות במעבדה. '
                        'המידע נטען מ־Cube דרך MCP, ללא LLM וללא מפתח OpenAI.</p>', elem_classes="cube-rtl")
                catalog_refresh = gr.Button("רענון הקטלוג דרך MCP", variant="primary", elem_id="cube-catalog-refresh")
                catalog_status = gr.HTML(status_html(CATALOG_READY), elem_id="cube-catalog-status", elem_classes="cube-rtl")
                catalog = gr.HTML("", elem_id="cube-catalog", elem_classes="cube-rtl")
                with gr.Accordion("הקטלוג וקריאת MCP בפורמט JSON", open=False, elem_classes="cube-rtl"):
                    catalog_raw = gr.Code(value="", language="json", label="מטא־נתונים שהתקבלו",
                                          interactive=False, elem_id="cube-catalog-json", elem_classes="cube-ltr")
        outputs = [question, chat, status, semantic, sql, parameters, evidence, usage,
                   ask, model_box, examples, clear, catalog_refresh]
        gr.on(triggers=[ask.click, question.submit], fn=respond,
              inputs=[question, chat, model_box], outputs=outputs,
              concurrency_limit=1, concurrency_id="cube-mcp", trigger_mode="once",
              api_name="ask_cube", api_visibility="private")
        catalog_refresh.click(fn=refresh_catalog,
                              outputs=[catalog_status, catalog, catalog_raw, catalog_refresh,
                                       ask, model_box, examples, clear, question],
                              concurrency_limit=1, concurrency_id="cube-mcp", trigger_mode="once",
                              api_name="cube_catalog", api_visibility="private")
        examples.change(fn=lambda selected: selected or "", inputs=examples, outputs=question,
                        queue=False, api_visibility="private")
        clear.click(fn=lambda: ([], "", "", "", "", "", status_html(READY if has_key else NO_KEY)),
                    outputs=[chat, semantic, sql, parameters, evidence, usage, status],
                    queue=False, api_visibility="private")
    return demo


def launch_chat_interface(*, cube_url, api_key, model=None, previous=None, inline=True):
    """Replace the previous loopback UI and return immediately to the notebook."""
    if previous is not None:
        previous.close()
    _allow_loopback_without_proxy()
    gr = _gradio()
    demo = create_chat_interface(cube_url=cube_url, api_key=api_key, model=model)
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
