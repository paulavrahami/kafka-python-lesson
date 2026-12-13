# מחברת 06 — שאלות בעברית ל־Cube דרך MCP ו־OpenAI

פתחו את [06_cube_doris_semantic_layer_HE.ipynb](06_cube_doris_semantic_layer_HE.ipynb). זהו עדכון למחברת Cube הקיימת, עם ממשק שאלות בעברית ושרת MCP מקומי. אין מחברת 06 נוספת ואין צורך להריץ קודם את 05 או 05ב.

לתרגיל Doris ו־Polaris בלבד, השתמשו ב־[05b_polaris_doris_fresh_start_HE.ipynb](05b_polaris_doris_fresh_start_HE.ipynb). אל תריצו את שני התרגילים בו־זמנית: הם משתמשים באותו בסיס Docker.

## 1. מעדכנים את כל הפרויקט

מתוך תיקיית `kafka-python-lesson` ב־PowerShell:

```powershell
git status
git pull --ff-only
cd iceberg_workshop
```

אם Git מציין ששינויים מקומיים מונעים עדכון, שמרו אותם לפני שממשיכים. אין צורך למחוק את הפרויקט או את נתוני Docker. למחשב חדש:

```powershell
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson\iceberg_workshop
```

## 2. מתקינים לאותו Python של ה־Notebook

אם קיימת `.venv-polaris` מהתרגיל הקודם:

```powershell
uv pip install --python .venv-polaris\Scripts\python.exe -r cube_stack\requirements.txt
```

אם עדיין אין סביבה, צרו אחת תחילה:

```powershell
uv python install 3.12
uv venv --python 3.12 .venv-polaris
uv pip install --python .venv-polaris\Scripts\python.exe -r cube_stack\requirements.txt
.\.venv-polaris\Scripts\python.exe -m ipykernel install --user --name polaris-lab --display-name "Python - Polaris Lab"
```

נדרש Python 3.12 ומעלה; גם סביבת 3.13 קיימת מתאימה. הקובץ כולל את תלות הבסיס ואת `mcp==1.29.0`, `httpx` ו־`ipywidgets`. לקוח OpenAI משתמש ב־Responses API דרך HTTPX, ולכן אינו דורש את חבילת `openai`.

ב־Linux/macOS השתמשו בנתיב `.venv-polaris/bin/python` במקום `Scripts\python.exe`.

ב־Cursor או VS Code פתחו את המחברת ובחרו **Select Kernel → Python Environments → .venv-polaris**. אם הסביבה אינה מופיעה, בחרו ישירות את קובץ ה־Python שלה. אפשר גם לפתוח JupyterLab:

```powershell
.\.venv-polaris\Scripts\python.exe -m jupyterlab
```

## 3. מפעילים Docker ומריצים את המחברת

פתחו Docker Desktop במצב Linux containers והמתינו למוכנות. שמרו עבודה וסיימו קודם שימוש במחברות 05/05ב/07 שמשתמשות באותו בסיס.

ברירת המחדל במחברת היא הרצה חיה:

```python
RUN_LIVE_CUBE = os.environ.get("CUBE_LAB_LIVE", "1") == "1"
START_BASE_STACK_AUTOMATICALLY = True
ENABLE_NATURAL_LANGUAGE = True
CLEAN_UP_NOW = False
```

בחרו **Restart Kernel and Run All**. המחברת:

1. בודקת שחבילות Python מותקנות לפני שינוי שירותים.
2. עוצרת ומכינה מחדש את פרויקטי המעבדה `ai-cube-doris-lab` ו־`ai-polaris-lab`, בלי מחיקת volumes. היא אינה עוצרת פרויקטי Docker אחרים.
3. בוחרת פורטים פנויים לכל שירותי הבסיס ול־Cube, ומדפיסה את הכתובות שנבחרו. למשל, `14000` הוא פורט Cube מועדף, אך הכתובת המודפסת היא הקובעת.
4. יוצרת topic וטבלה חדשים לריצה, ומעבירה שתי אצוות דרך Kafka ו־Flink אל Iceberg.
5. משווה בין Python, Doris ו־Cube ומאמתת רעננות נתונים.
6. מפעילה בדיקת MCP אמיתית: גילוי כלים, שליפת מדדים, SQL שנוצר ודחיית SQL חופשי.
7. מבקשת מפתח OpenAI מקומי ומציגה את ממשק השאלות.
8. משאירה את השירותים פעילים לשאלות אחרי סיום Run All.

אין צורך למחוק ידנית containers או volumes. האתחול מפסיק עבודות פעילות בבסיס המעבדה, ולכן אינו מתאים לשימוש מקביל של כמה מחברות באותו Docker.

לקריאת המחברת ללא Docker וללא API שנו `RUN_LIVE_CUBE=False`. במצב זה מוצגים חישובים ותכנון בלבד; אין הוכחה לחיבור חי.

## 4. מזינים מפתח OpenAI מקומית

בתא **14.2** תופיע בקשת קלט מוסתרת:

```text
OpenAI API key (hidden; Enter to skip):
```

הדביקו את המפתח בתיבת הקלט של ה־kernel. אל תכתבו אותו בקוד המחברת ואל תשלחו אותו בצ'אט. הוא נשמר בזיכרון הריצה, אינו נכתב לקובץ ואינו מוכנס למאפייני ה־widgets. אם `OPENAI_API_KEY` כבר קיים בסביבה שממנה התחיל ה־kernel, התא ישתמש בו.

אם תלחצו Enter בלי מפתח, בדיקות הנתונים וה־MCP עדיין יכולות להסתיים, אבל כפתור השאלה יישאר כבוי. להזנת מפתח מאוחרת, הריצו שוב את תא **14.2** ואחריו את תא הממשק **14.3**. אין צורך להפעיל מחדש את כל הנתונים.

ברירת המחדל היא **`gpt-5.4-mini`**. אפשר לשנות את המודל בשדה הממשק, או להגדיר `OPENAI_MODEL` לפני הפעלת ה־kernel. נדרש מודל בעל תמיכה ב־Responses API, בקריאות כלים וב־Structured Outputs, ושהחשבון שלכם מורשה להשתמש בו.

ה־API מחויב בנפרד ממנוי ChatGPT. כל לחיצה על כפתור השאלה עשויה ליצור כמה בקשות API. עצם פתיחת הממשק או הזנת המפתח אינה שולחת בקשה למודל.

## 5. שואלים ובודקים את הראיות

בתא **14.3** כתבו שאלה ולחצו **שאל את Cube**. כל שאלה עצמאית; אין זיכרון שיחה בין הלחיצות.

| שאלה לדוגמה | מה אפשר לבדוק מול נתוני המעבדה אחרי שתי האצוות |
|---|---|
| כמה אירועים תקינים וכמה פניות ייחודיות מופיעים בהיסטוריה? | 5 אירועים ו־4 פניות ייחודיות |
| הצג אירועים ופניות ייחודיות לפי עדיפות בעת האירוע | `high`: ‏3 ו־3; `low`: ‏1 ו־1; `medium`: ‏1 ו־1 |
| כמה אירועים ופניות ייחודיות מופיעים באירועים בעדיפות גבוהה? | 3 אירועים ו־3 פניות ייחודיות בהיסטוריה המסוננת |
| מה ההבדל בין מספר אירועים למספר פניות ייחודיות? | הסבר של שני המדדים מתוך המודל |
| כמה פניות פתוחות כרגע? | הסבר שאין במודל מצב אחרון לכל פנייה, ולכן אי אפשר להסיק את המספר הזה |

המספרים בטבלה הם ציפיות ניסוי שנבדקות מול הנתונים; הם אינם תשובות LLM שנוצרו מראש.

מתחת לתשובה פתחו את פירוט קריאות **MCP**. אפשר לראות את המודל שנקרא, שם הכלי, הארגומנטים, השאילתה הסמנטית והנתונים שהוחזרו. תשובה מספרית מתקבלת כמבוססת נתונים רק אם הייתה קריאת `query_metrics` תקינה. מנגנון זה אינו בודק אוטומטית שכל ניסוח או השוואה של המודל נכונים — בדקו התאמה בין התשובה, השאלה והראיות.

הנתונים הם **היסטוריית אירועים מסוננת**. סטטוס ועדיפות מתארים את רגע האירוע. ספירת פניות ייחודיות בקבוצות אינה ניתנת בהכרח לסכימה: אותה פנייה יכולה להופיע ביותר מקבוצה אחת. לסך הכול יש לבקש שאילתה ללא פילוח.

אם ה־widgets אינם מוצגים, השתמשו בתא **14.4**: שנו שם `RUN_EXAMPLE_QUESTION=True`, ערכו את `QUESTION_HE` והריצו רק את התא. הוא מפעיל את אותו לקוח OpenAI ואת אותו מסלול MCP ומציג תשובה ופרטי כלים בטקסט.

## 6. מה עובר דרך MCP?

```mermaid
flowchart TD
    Notebook["מחברת וממשק שאלות"] -->|"שאלה ומטא־דאטה"| OpenAI["OpenAI Responses"]
    OpenAI -->|"בקשה להפעיל כלי"| Client["לקוח MCP במחשב"]
    Client -->|"stdio: tools/call"| Server["שרת MCP מקומי"]
    Server -->|"שאילתה סמנטית"| Cube["Cube Core"]
    Cube -->|"SQL"| Doris["Doris"]
    Server -->|"תוצאות דרך הלקוח"| OpenAI
    OpenAI -->|"תשובה בעברית"| Notebook
```

זהו **מתאם MCP מקומי שנוסף לפרויקט**, המשתמש ב־MCP Python SDK הרשמי. אין תלות ב־Cube Cloud או במוצר MCP מנוהל של Cube. OpenAI אינו מתחבר ישירות לכתובת localhost; קוד Python המקומי מפעיל את הכלים ומחזיר את התוצאות למודל.

| כלי MCP | תפקיד |
|---|---|
| `get_semantic_model` | קריאת שמות המדדים, הממדים וההסברים מ־Cube |
| `query_metrics` | שליפת מדדים מצרפיים, עם סינון ופילוח מוגבלים, עד 100 קבוצות |
| `explain_query` | קבלת SQL עם הפרמטרים ש־Cube יצר לאותה שאילתה |

מפתח OpenAI נשאר בתהליך הלקוח ואינו מועבר לשרת MCP. לשם יצירת התשובה נשלחים ל־OpenAI השאלה, המודל הסמנטי וראיות הכלים. בקשות Responses משתמשות ב־`store=False`; זהו דגל API ואינו הבטחה לגבי כל מדיניות שמירת הנתונים של השירות.

הכלים אינם מקבלים SQL חופשי, כתובות יעד מהמודל או פעולות כתיבה. הם מוגדרים למודל המקומי של המעבדה ולמדדים שלו.

## 7. סיום והרצה חוזרת

בסיום השאלות, בתא הניקוי האחרון שנו:

```python
CLEAN_UP_NOW = True
```

הריצו **רק את תא הניקוי**. הוא עוצר את Cube של הריצה, מבטל את משימת Flink וסוגר sessions. שירותי הבסיס וה־volumes נשמרים. לאחר מכן, לריצה חדשה, בחרו Restart Kernel and Run All. סגירת kernel משחררת את המפתח שהוזן בזיכרונו.

אם כבר סגרתם את ה־kernel, התחילו את המחברת מחדש; תא ההכנה מטפל בשני פרויקטי המעבדה ובוחר פורטים פנויים. אין צורך ב־`docker system prune` או במחיקת volumes.

## 8. פתרון תקלות

| הודעה או תופעה | פעולה |
|---|---|
| חסרות `mcp` או `ipywidgets` | התקינו את `cube_stack/requirements.txt` לתוך אותו Python שמופיע כ־Kernel executable והפעילו מחדש את ה־kernel |
| תיבת מפתח אינה גלויה | בדקו את בקשת הקלט בראש חלון המחברת/VS Code; אפשר להשתמש ב־`OPENAI_API_KEY` בסביבת ה־kernel |
| הכפתור כבוי | הזינו מפתח בתא 14.2 והריצו מחדש את תא 14.3 |
| HTTP 401 | בדקו שהזנתם מפתח API תקף |
| HTTP 403 או 404 | בדקו גישה למודל ושם מודל בשדה הממשק |
| HTTP 429 | בדקו מכסה, חיוב וקצב בקשות בחשבון API |
| הממשק אינו מוצג | השתמשו בתא השאלה הישירה 14.4 או ב־JupyterLab |
| MCP אינו מגיע ל־Cube | ודאו ש־Cube והבדיקה `MCP_LIVE_VERIFIED` הושלמו ושלא הופעל תא הניקוי |
| `port is already allocated` | התחילו ריצה חדשה לאחר ניקוי; הפורטים נבחרים בתא ההכנה לפני יצירת `lab` |
| שאלה על מצב נוכחי או זמן טיפול | המודל הנוכחי מכיל היסטוריית אירועים בלבד; הרחבת המודל נדרשת כדי לחשב את המדד המבוקש |

## 9. בדיקות והיקף האימות

מתוך `iceberg_workshop` ובאותה סביבת Python:

```powershell
.\.venv-polaris\Scripts\python.exe -m unittest discover -s tests -p "test_cube*.py" -v
.\.venv-polaris\Scripts\python.exe cube_stack\smoke_test.py --live --fresh-start --mcp
```

הפקודה השנייה מאתחלת את שתי המעבדות ומנקה את משאבי הריצה בסיום. אין להריץ אותה במקביל למחברת פעילה.

בדיקת האינטגרציה מאמתת Cube, Doris, Iceberg ו־MCP אמיתי. בדיקות הלקוח מדמות תשובות OpenAI כדי לבדוק הפעלת כלים, שגיאות והצגת ראיות בלי חיוב API. **בדיקות אלו אינן קריאה חיה ל־OpenAI**; הקריאה החיה מתבצעת במחשב שלכם לאחר הזנת המפתח ושאלה.

מקורות: [MCP Python SDK](https://github.com/modelcontextprotocol/python-sdk), [MCP stdio](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports), [OpenAI function calling](https://developers.openai.com/api/docs/guides/function-calling), [gpt-5.4-mini](https://developers.openai.com/api/docs/models/gpt-5.4-mini), [OpenAI API quickstart](https://developers.openai.com/api/docs/quickstart).
