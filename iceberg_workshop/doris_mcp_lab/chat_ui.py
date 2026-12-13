"""Notebook UI for independent Hebrew questions through the OpenAI SDK and official Doris MCP.

The API key stays in Python callback closures, never in a widget's serializable
state. Import and construction do not call OpenAI, MCP, or Doris.
"""
from __future__ import annotations

import asyncio
import html
import json

from .natural_language import DEFAULT_MODEL, ask_doris_sync

SAMPLES = [
    "כמה אירועים תקינים וכמה פניות ייחודיות יש בנתונים?",
    "הצג את מספר האירועים ואת מספר הפניות הייחודיות לפי עדיפות בעת האירוע.",
    "כמה פניות ייחודיות מופיעות באירועים בעדיפות גבוהה?",
    "מה ההבדל בין מספר אירועים למספר פניות ייחודיות?",
    "האם אפשר לדעת כמה פניות פתוחות כרגע מתוך הטבלה הזו?",
]


def create_chat_interface(*, config, api_key, model=None):
    """Return an interactive VBox; external requests begin only on an Ask click."""
    try:
        import ipywidgets as widgets
    except ImportError:
        raise RuntimeError("Install doris_mcp_lab/requirements.txt, including ipywidgets, in the selected kernel.") from None

    has_key = isinstance(api_key, str) and bool(api_key.strip())
    question = widgets.Textarea(value=SAMPLES[0], placeholder="כתבו שאלה על מדדי הפניות...",
                                layout=widgets.Layout(width="100%", height="90px"))
    examples = widgets.Dropdown(options=[("בחרו שאלה לדוגמה", "")] + [(q, q) for q in SAMPLES],
                                layout=widgets.Layout(width="100%"))
    model_box = widgets.Text(value=model or DEFAULT_MODEL, description="מודל:",
                             layout=widgets.Layout(width="360px"))
    ask = widgets.Button(description="שאל את Doris", button_style="primary", disabled=not has_key)
    status, answer, evidence = widgets.HTML(), widgets.HTML(), widgets.HTML()
    details = widgets.Accordion(children=[evidence], selected_index=None)
    details.set_title(0, "פרטי קריאות MCP ותוצאות הנתונים")
    state = {"busy": False, "task": None}

    def escaped(value):
        text = str(value)
        if has_key:
            text = text.replace(api_key.strip(), "[REDACTED]")
        password = getattr(config, "password", "")
        if password:
            text = text.replace(password, "[REDACTED]")
        return html.escape(text)

    def message(widget, text):
        widget.value = '<div dir="rtl" style="text-align:right;white-space:pre-wrap">' + escaped(text) + '</div>'

    def selected(change):
        if change["new"]:
            question.value = change["new"]

    examples.observe(selected, names="value")
    message(status, "מוכן לשאלה. כל שאלה נבדקת בנפרד, ללא זיכרון של שאלות קודמות." if has_key else
            "לא הוזן מפתח OpenAI. הריצו שוב את תא המפתח ואת תא יצירת הממשק.")

    async def run_question(text, selected_model):
        try:
            result = await asyncio.to_thread(ask_doris_sync, text, config=config,
                                             api_key=api_key, model=selected_model)
            message(answer, result["answer_he"])
            trace = {"status": result["status"], "model": result["model"],
                     "query_evidence_available": result.get("query_evidence_available"),
                     "usage": result.get("usage"), "llm_requests": result.get("llm_requests"),
                     "tool_trace": result.get("tool_trace", [])}
            evidence.value = '<pre dir="ltr" style="max-height:420px;overflow:auto;white-space:pre-wrap">' + escaped(
                json.dumps(trace, ensure_ascii=False, indent=2)) + '</pre>'
            labels = {"LIVE_MCP_ANSWER": "התקבלה תשובה עם נתונים שנקראו דרך MCP.",
                      "MODEL_EXPLANATION_ONLY": "התקבל הסבר על מבנה הנתונים או על הגדרות התרגיל.",
                      "CLARIFICATION_REQUIRED": "נדרשת הבהרה; כללו אותה בניסוח השאלה הבאה.",
                      "INSUFFICIENT_EVIDENCE": "אין תוצאת נתונים מספקת לאישור תשובה מספרית."}
            message(status, labels.get(result["status"], "הבקשה הסתיימה; עיינו בפרטי הקריאות."))
        except Exception as exc:
            message(status, "הבקשה לא הושלמה.")
            message(answer, str(exc))
        finally:
            state["busy"], state["task"] = False, None
            ask.disabled = not has_key
            question.disabled = examples.disabled = model_box.disabled = False

    def clicked(_):
        if state["busy"] or not has_key:
            return
        text, selected_model = question.value.strip(), model_box.value.strip()
        if not text or not selected_model:
            message(status, "יש למלא שאלה ושם מודל לפני השליחה.")
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            message(status, "לא נמצאה לולאת אירועים של המחברת. השתמשו בתא הקריאה הישירה ל־ask_doris_sync.")
            return
        state["busy"] = True
        ask.disabled = question.disabled = examples.disabled = model_box.disabled = True
        answer.value = evidence.value = ""
        details.selected_index = None
        message(status, "בודק את הסכמה ושואל את Doris דרך MCP... המתינו לסיום לפני ניקוי השירותים.")
        state["task"] = loop.create_task(run_question(text, selected_model))

    ask.on_click(clicked)
    heading = widgets.HTML('<style>.doris-mcp-chat textarea{direction:rtl;text-align:right}</style>'
                           '<h3 dir="rtl">שאלות בעברית על הנתונים ב־Doris</h3>')
    panel = widgets.VBox([heading, examples, question, widgets.HBox([ask, model_box]), status, answer, details],
                         layout=widgets.Layout(width="100%"))
    panel.add_class("doris-mcp-chat")
    return panel
