# מחברת 05c — חיבור ל־Doris דרך MCP ו־OpenAI SDK

פתחו את [05c_doris_mcp_openai_HE.ipynb](05c_doris_mcp_openai_HE.ipynb).

המחברת מדגימה חיבור ל־**שרת MCP הרשמי של Apache Doris**, גילוי כלים ומבנה טבלה, ביצוע SQL, ואז צ׳אט **Gradio בעברית** באמצעות **OpenAI Python SDK**, עם מפתח מקובץ `.env`. הנתונים נמצאים בטבלת Iceberg חיצונית, עם Polaris כקטלוג ו־MinIO כאחסון. Cube אינו משתתף במסלול הזה.

## איזו מחברת לבחור?

| מחברת | המטרה |
|---|---|
| `05b_polaris_doris_fresh_start_HE.ipynb` | Doris ו־Flink מעל Polaris, עם בחירת פורטים והתחלה מחדש |
| **`05c_doris_mcp_openai_HE.ipynb`** | **גישה ישירה ל־Doris דרך שרת MCP רשמי, SQL ושאלות בעברית עם OpenAI SDK** |
| `06_cube_doris_semantic_layer_HE.ipynb` | מודל מדדים מרכזי ב־Cube, עם גישה דרך MCP וממשק שאלות |

05c עצמאית ומכינה נתונים משלה. אין צורך להריץ את 05ב או את 06 לפניה. סיימו קודם עבודה במחברת אחרת המשתמשת ב־`ai-polaris-lab`.

## 1. מעדכנים את המאגר

מתוך תיקיית `kafka-python-lesson` ב־PowerShell:

```powershell
git status
git pull --ff-only
cd iceberg_workshop
```

למחשב חדש:

```powershell
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson\iceberg_workshop
```

נדרש כל המאגר, כולל `polaris_stack` ו־`doris_mcp_lab`. הורדת המחברת בלבד אינה מספיקה.

אם Git עוצר בגלל שינויים מקומיים במחברת 05c, אפשר לשמור **רק אותה** ב־stash ואז לעדכן. מתוך תיקיית המאגר הראשית:

```powershell
git stash push -m "05c local notebook before Gradio update" -- iceberg_workshop/05c_doris_mcp_openai_HE.ipynb
git pull --ff-only
```

הגרסה המקומית נשמרת ב־`git stash list`; אין להחזיר אותה מעל המחברת המעודכנת לפני ההדגמה. אם יש שינויים בקבצים נוספים, שמרו גם אותם בנפרד. פעולות Git אינן מאתחלות את ה־Kernel או את Docker.

## 2. יוצרים סביבת Python ייעודית

**השתמשו בסביבה נפרדת ל־05c:** שרת Doris MCP 1.0.0 משתמש ב־MCP SDK 2.0.1, בעוד מחברת Cube 06 מקבעת MCP SDK 1.29.0. התקנה בסביבה נפרדת מאפשרת להריץ את שתי המחברות עם התלויות המתאימות.

מתוך `iceberg_workshop`:

```powershell
uv python install 3.13
uv venv --python 3.13 .venv-doris-mcp
uv pip install --python .venv-doris-mcp\Scripts\python.exe -r doris_mcp_lab\requirements.txt
.\.venv-doris-mcp\Scripts\python.exe -m ipykernel install --user --name doris-mcp-lab --display-name "Python - Doris MCP Lab"
```

נדרש Python 3.12 ומעלה; אין תלות בגרסת patch מסוימת. אם הסביבה כבר קיימת, הריצו את פקודת התקנת הדרישות בלבד.

ב־Cursor או VS Code:

1. פתחו את כל תיקיית הפרויקט ואת מחברת 05c.
2. לחצו **Select Kernel** ובחרו **Python - Doris MCP Lab**.
3. אם השם אינו מופיע, בחרו את `iceberg_workshop\.venv-doris-mcp\Scripts\python.exe`.
4. בדקו בתא הבקרה את `Kernel executable`.

אפשר לפתוח גם JupyterLab:

```powershell
.\.venv-doris-mcp\Scripts\python.exe -m jupyterlab
```

ב־Linux/macOS:

```bash
uv python install 3.13
uv venv --python 3.13 .venv-doris-mcp
uv pip install --python .venv-doris-mcp/bin/python -r doris_mcp_lab/requirements.txt
.venv-doris-mcp/bin/python -m ipykernel install --user --name doris-mcp-lab --display-name "Python - Doris MCP Lab"
.venv-doris-mcp/bin/python -m jupyterlab
```

הדרישות כוללות שרת Doris MCP רשמי, MCP SDK, OpenAI SDK, חבילת ניתוח SQL, Gradio ו־python-dotenv. אין צורך להתקין שרת MCP נפרד ב־Docker או להוסיף פורט MCP ב־Compose.

## 3. פותחים Docker ומריצים

פתחו Docker Desktop במצב Linux containers והמתינו למוכנות. במחברת ברירת המחדל היא הרצה חיה:

```python
RUN_LIVE_DORIS_MCP = os.environ.get("DORIS_MCP_LIVE", "1") == "1"
BUILD_IMAGES = True
ENABLE_NATURAL_LANGUAGE = True
CLEAN_UP_NOW = False
```

בחרו **Restart Kernel and Run All**, או התקדמו תא אחר תא.

בתחילת ההרצה המחברת בודקת תלויות, מאתחלת את פרויקט `ai-polaris-lab` ובוחרת פורטים פנויים. היא שומרת את ה־volumes. האתחול מפסיק עבודות פעילות באותו פרויקט, ולכן יש לסיים קודם שימוש במחברות 05/05ב/06/07 שמשתמשות באותו בסיס. פרויקטי Docker אחרים אינם נעצרים.

אין צורך למחוק ידנית containers או volumes. הכתובות המודפסות במחברת הן הקובעות; פורט MySQL של Doris עשוי להשתנות אם הפורט המועדף תפוס.

**הרצה חוזרת של תא אצווה:** בסעיפים 6 ו־10 אפשר לחזור על התא אם השליחה ל־Kafka כבר אומתה והכשל התרחש בבדיקת הטבלה. המחברת בודקת את הוכחת השליחה השמורה ואת ה־offset העדכני, ואז חוזרת לאימות הנתונים בלי לפרסם שוב. מצב `LIVE_KAFKA_ALREADY_PUBLISHED` עם `messages_sent: 0` מאשר שימוש בשליחה הקיימת בלבד; רק המשך התא מאמת את נתוני Iceberg/Doris ומסמן שהשלב הושלם. אין לחזור לאצווה הראשונה לאחר שהאצווה השנייה נוסתה.

אם ניסיון השליחה נשאר `ATTEMPTED_OR_UNCERTAIN`, המחברת אינה שולחת שוב. שמרו את השגיאה הראשונה ואת פלט `print(lab.base._sent)` לצורך אבחון. אפשר לסיים את הריצה בתא הניקוי ואז לבחור **Restart Kernel and Run All** לריצה חדשה. אין לאפס ידנית את `_sent` או את דגלי השלבים. שימו לב: **Run All** באותו Kernel אינו מתחיל ריצה חדשה.

להרצה מקומית ללא שירותים שנו `RUN_LIVE_DORIS_MCP=False`. במצב הזה אין Docker, אין חיבור MCP ואין בקשת מפתח או API; מוצגים תכנון ונתונים צפויים בלבד.

## 4. מה המחברת מבצעת?

1. מפעילה Kafka, Flink, Polaris, PostgreSQL, MinIO ו־Doris.
2. יוצרת topic, namespace וטבלת Iceberg ייחודיים לריצה.
3. שולחת אצווה ראשונה ומשווה רשומות מדויקות בין Python, Flink ו־Doris.
4. יוצרת משתמש Doris חדש, בעל `SELECT_PRIV` על טבלת הריצה בלבד.
5. מפעילה את **השרת הרשמי** באמצעות `python doris_mcp_lab/server_launcher.py --transport stdio`, עם תיקון תאימות ממוקד לזיהוי גרסת Doris.
6. מבצעת MCP initialization ו־`tools/list`, וקוראת את מבנה הטבלה.
7. מריצה SQL מפורש דרך MCP ומציגה את התוצאה.
8. מאמתת שלוש שאילתות מצרפיות ואת דחייתה של פעולת כתיבה בשרת הרשמי.
9. שולחת אצווה שנייה, ממתינה ל־snapshot חדש וחוזרת על ההשוואה דרך MCP.
10. טוענת מפתח מקובץ `.env` ופותחת צ׳אט Gradio בעברית באמצעות OpenAI SDK.

לא נדרשת העתקה לטבלה פנימית ב־Doris. כל פעולת MCP פותחת תהליך מקומי זמני וסוגרת אותו בסיום. בדיקת האצווה השנייה מוכיחה קריאה עדכנית של הנתונים, ולא התנהגות מטמון של תהליך MCP מתמשך.

**תאימות לגרסת הסביבה:** חבילת MCP הרשמית `1.0.0` אינה מזהה את הסיומת `-release` שמדווחת תמונת Doris של המעבדה, ולכן מחזירה `DORIS_VERSION_UNKNOWN`. הקובץ `server_launcher.py` מוסיף תמיכה בסיומת זו למפענח הגרסה ואז מפעיל את נקודת הכניסה הרשמית. הגרסה האמיתית שנקראה מהשרת, ההרשאות, בדיקות היכולות וגבולות השאילתות נשמרים. אין שינוי בקובצי החבילה המותקנת ואין צורך בפעולה ידנית; המחברת משתמשת ב־launcher אוטומטית. התיקון מוגבל לחבילה ולמפענח שנבדקו, וגרסאות או סיומות לא מוכרות עדיין אינן מאושרות.

## 5. איך OpenAI SDK ו־MCP עובדים יחד?

```mermaid
flowchart TD
    UI["Gradio: שאלה בעברית"] --> Client["Python: OpenAI SDK ולקוח MCP"]
    Client -->|"שאלה, כלים ומבנה טבלה"| OpenAI["OpenAI Responses API"]
    OpenAI -->|"function_call"| Client
    Client -->|"stdio: tools/call"| MCP["שרת Doris MCP הרשמי"]
    MCP -->|"MySQL protocol"| Doris["Apache Doris"]
    Doris -->|"קטלוג ומטא־דאטה"| Polaris["Apache Polaris"]
    Doris -->|"קריאת קבצים"| MinIO["MinIO: קובצי Iceberg"]
    MCP -->|"תוצאת כלי"| Client
    Client -->|"function_call_output"| OpenAI
    OpenAI -->|"תשובה בעברית"| UI
```

הקוד משתמש ב־`AsyncOpenAI` וב־`client.responses.create(...)` מה־SDK הרשמי. OpenAI בוחר כלי ומנסח SQL; Python מפעיל את הכלי דרך MCP ומחזיר למודל את הנתונים.

OpenAI אינו צריך להתחבר ל־localhost. אין צורך לחשוף את Doris או את MCP לאינטרנט. הבקשות ל־OpenAI נשלחות מהלקוח המקומי.

ארבעת הכלים הנבחרים מתוך הפרסום של השרת הרשמי:

| כלי | תפקיד |
|---|---|
| `doris_catalog_list_tables` | גילוי טבלת התרגיל |
| `doris_catalog_get_table_context` | קריאת מבנה הטבלה |
| `doris_query_execute_query` | שאילתת SELECT |
| `doris_query_explain_query` | תוכנית הביצוע של השאילתה |

המחברת מגבילה שאילתות לטבלת הריצה ולתוצאות מוגבלות. השרת הרשמי בודק קריאה בלבד, וחשבון Doris אוכף הרשאה לטבלה המסוימת. אלה גבולות נפרדים מהנחיות המודל.

## 6. טוענים מפתח מקובץ `.env` ופותחים Gradio

המחברת טוענת את `OPENAI_API_KEY` ואת `OPENAI_MODEL` מקובץ `.env` מקומי. אפשר להשתמש בקובץ שבתיקיית `iceberg_workshop` או בקובץ `.env` שכבר קיים בתיקיית המאגר הראשית.

אם אין קובץ בתיקיית `iceberg_workshop`, אפשר ליצור אותו מהתבנית. מתוך התיקייה הזו ב־PowerShell:

```powershell
if (-not (Test-Path .env)) {
    Copy-Item doris_mcp_lab\.env.example .env
}
notepad .env
```

השלימו את המפתח בקובץ ושמרו אותו:

```dotenv
OPENAI_API_KEY=
OPENAI_MODEL=gpt-5.4-mini
```

שמרו ערכים אחרים שכבר קיימים בקובץ. הקובץ המקומי `.env` מוחרג מ־Git; רק התבנית הריקה נשמרת במאגר.

**סדר העדיפות לערכים לא ריקים:** משתני הסביבה של ה־Kernel, אחריהם `iceberg_workshop/.env`, ואחריהם `.env` בתיקיית המאגר הראשית. אם אין שם מודל, נעשה שימוש ב־`gpt-5.4-mini`. אם קיים `OPENAI_API_KEY` בסביבת ה־Kernel, עריכת הקובץ אינה מחליפה אותו.

בסעיף **11.1** המחברת קוראת את ההגדרות ומציגה רק מצב טעינה, שם מודל ונתיבי הקבצים. אין `getpass`, אין תיבת קלט מוסתרת ואין המתנה להזנה. ללא מפתח תקין, בדיקות MCP ו־SQL עדיין זמינות והצ׳אט מציג הנחיה להשלמת ההגדרה.

בסעיף **11.2** נפתח צ׳אט Gradio מקומי. התא מסיים את הריצה והממשק נשאר זמין בתוך המחברת וגם בכתובת `http://127.0.0.1:<port>` שמודפסת בפלט. הפורט נבחר בפועל בזמן ההפעלה; השתמשו בקישור המודפס. אם התצוגה המוטמעת אינה מופיעה ב־Cursor או ב־VS Code, פתחו את הקישור בדפדפן.

כתבו שאלה ולחצו **שאל את Doris**, או שלחו באמצעות Enter. אפשר לשנות את שם המודל בשדה הממשק. נדרש מודל עם Responses, קריאות כלים ו־Structured Outputs שהחשבון שלכם מורשה להשתמש בו.

שאלות לדוגמה:

- כמה אירועים תקינים וכמה פניות ייחודיות יש בהיסטוריית האירועים?
- הצג את מספר האירועים ואת מספר הפניות הייחודיות לפי עדיפות בעת האירוע.
- כמה פניות ייחודיות מופיעות באירועים בעדיפות גבוהה?
- האם אפשר לדעת כמה פניות פתוחות כרגע מתוך הטבלה הזו?

היסטוריית השאלות והתשובות נשארת בתצוגת הצ׳אט. **כל שאלה נשלחת למודל באופן עצמאי**, בלי ההיסטוריה כהקשר. אפשר לנקות את התצוגה. עברית מוצגת מימין לשמאל; SQL ו־JSON משמאל לימין. פתחו את פירוט MCP כדי לראות את ה־SQL, את תוצאות הכלים ואת נתוני השימוש.

**הצגת ראיות אינה בדיקה מתמטית אוטומטית של כל משפט שהמודל מנסח**; השוו את התשובה לשאלה ולנתונים.

אחרי עריכת `.env`, הריצו מחדש את **11.1 ולאחריו 11.2**, באותו Kernel. תא 11.2 סוגר את מופע Gradio הקודם של המחברת ופותח מופע מעודכן. המתינו לסיום שאלה פעילה לפני החלפת הממשק.

בסעיף **11.3** אפשר לשלוח שאלה ישירות מקוד Python: שנו `RUN_EXAMPLE_QUESTION=True`, ערכו את `QUESTION_HE` והריצו את התא. זהו אותו SDK ואותו חיבור MCP, עם המפתח שנטען בסעיף 11.1.

חיוב API נפרד ממנוי ChatGPT. טעינת `.env` ופתיחת Gradio אינן שולחות בקשת מודל; כל שליחת שאלה יכולה ליצור כמה בקשות API. המפתח נשאר בקובץ המקומי ובזיכרון תהליך Python, ואינו נכתב לקוד המחברת, לפלט או להגדרות הדפדפן. הוא אינו נמסר לתהליך שרת MCP. השאלה, מבנה הטבלה ותוצאות הכלים נשלחים ל־OpenAI לצורך התשובה.

### עדכון כאשר המעבדה כבר פועלת והגעתם לסעיף 11

1. אם תא המפתח הישן עדיין ממתין לקלט, לחצו **Interrupt** ושמרו את אותו Kernel.
2. עדכנו את המאגר ב־`git pull --ff-only`. אם שינויים מקומיים במחברת מונעים את העדכון, השתמשו בפקודת ה־stash הממוקדת בסעיף 1.
3. מתוך `iceberg_workshop`, התקינו את הדרישות המעודכנות באותה סביבה:

```powershell
uv pip install --python .venv-doris-mcp\Scripts\python.exe -r doris_mcp_lab\requirements.txt
```

4. טענו בעורך את תוכן המחברת המעודכן, תוך שמירה על אותו Kernel, והגדירו את `.env`.
5. הריצו רק את **11.1 ואז 11.2**. הם טוענים מחדש את מודולי ההגדרות והממשק ובונים את `MCP_CONFIG` מהחשבון הקיים של `lab`. כתובת השירות, משתמש הקריאה והטבלה של הריצה נשמרים.

במסלול ההמשך הזה אין להריץ מחדש את תא הבקרה או את תא הכנת המעבדה: אלה מתחילים ריצה חדשה. אם כבר בוצע Restart Kernel ואבדו משתני הריצה, יש להריץ את המחברת מראשיתה כדי לשחזר את מצב המעבדה.

## 7. מה אמור להתקבל?

| מדד | אצווה ראשונה | אחרי האצווה השנייה, במצטבר |
|---|---:|---:|
| אירועים תקינים | 2 | 5 |
| פניות ייחודיות | 2 | 4 |
| אירועים בעדיפות גבוהה | 1 | 3 |
| פניות ייחודיות באירועי עדיפות גבוהה | 1 | 3 |

הנתונים מתארים **היסטוריית אירועים מסוננת**, ולא מצב נוכחי של כל פנייה. `status='open'` מציין אירוע פתיחה היסטורי. אותה פנייה יכולה להופיע בכמה קבוצות עדיפות, ולכן אין לסכם אוטומטית ספירות ייחודיות של קבוצות.

הגדרות `COUNT(*)` ו־`COUNT(DISTINCT ticket_id)` נמסרות למודל כהגדרות התרגיל. הן אינן מודל סמנטי מנוהל של Cube או dbt. מבנה הטבלה והנתונים עצמם נקראים דרך MCP.

דוח מלא יכיל `LIVE_DORIS_MCP_VERIFIED`. תוצאות נשמרות ב־`outputs/notebook05c_<run_id>/`. הדוח האוטומטי מאמת את שרת MCP והנתונים; הוא אינו טוען שבוצעה קריאה חיה ל־OpenAI.

## 8. סיום והרצה מחדש

בסיום השאלות, המתינו לסיום הבקשה הפעילה. בתא הניקוי האחרון שנו:

```python
CLEAN_UP_NOW = True
```

הריצו רק את תא הניקוי. תחילה הוא סוגר את שרת Gradio של המחברת, ואז מוחק את משתמש הקריאה שנוצר לריצה, מבטל את משימת Flink שלה וסוגר sessions. שירותי הבסיס וה־volumes נשמרים.

אם ה־kernel נסגר בלי ניקוי, התחלה מחדש תכין פרויקט וטבלה חדשים. משתמש הקריאה הישן עשוי להישאר עם הרשאה לטבלה הישנה; הוא אינו משמש את הריצה החדשה. לכן עדיף להשלים את תא הניקוי לפני סגירת המחברת.

לריצה חדשה בחרו **Restart Kernel and Run All**. אין צורך ב־`docker system prune` או במחיקת נתונים.

## 9. פתרון תקלות

| תופעה | מה לבדוק |
|---|---|
| שגיאת גרסאות או חסרה חבילה | בחרו `.venv-doris-mcp` והתקינו אליה את הדרישות; סביבת Cube משתמשת ב־MCP SDK אחר |
| `port is already allocated` | הפורטים נבחרים בתא ההכנה. התחילו ריצה חדשה אחרי ניקוי אם שירות אחר תפס פורט לאחר הבחירה |
| חיבור MCP נכשל | ודאו ששלבי הנתונים ומשתמש הקריאה הושלמו; בדקו את פורט MySQL המודפס, ולא את פורט HTTP |
| גילוי סכמת טבלה נכשל | ודאו שהקטלוג `lake` וה־namespace של הריצה מוכנים; אספו diagnostics לפני ניקוי |
| שגיאת SQL או חריגה מטווח הטבלה | קראו את SQL ואת שגיאת הכלי; הניסוח צריך להתייחס לטבלת התרגיל ולמבנה שנקרא בפועל |
| כפתור שאלה כבוי | השלימו `OPENAI_API_KEY` בקובץ `.env`, והריצו מחדש את 11.1 ואת 11.2 |
| HTTP 401 | בדקו מפתח OpenAI API תקף |
| HTTP 403/404 | בדקו הרשאה למודל ושם מודל תקין |
| HTTP 429 | בדקו מכסה, חיוב וקצב בקשות בחשבון OpenAI API |
| Gradio אינו מוצג בתוך המחברת | פתחו בדפדפן את הכתובת המקומית המודפסת בתא 11.2; אפשר גם להשתמש בתא השאלה הישירה 11.3 |
| קובץ `.env` נערך והמפתח לא השתנה | בדקו אם `OPENAI_API_KEY` כבר מוגדר בסביבת ה־Kernel ומקבל עדיפות; הריצו מחדש את 11.1 ואת 11.2 |
| תא המפתח הישן ממתין לקלט | עצרו אותו ב־Interrupt והשתמשו בתא 11.1 המעודכן, שקורא את הקובץ ללא בקשת קלט |
| `batch1 was already attempted` או `batch2 was already attempted` בתא הישן | עדכנו את המחברת ואת `doris_mcp_lab/lab.py` מהמאגר. בתאים המעודכנים משתמשים ב־`ensure_batch_published`: שליחה שכבר אומתה נבדקת בלי לפרסם שוב, וניסיון לא ודאי נשאר חסום. אחרי עדכון המחלקה ב־Kernel שכבר פעיל, התחילו ריצה חדשה עם **Restart Kernel and Run All**. |
| `config must be the MCPConfig supplied by lab.mcp_config` | אחרי טעינה מחדש של מודול MCP נדרש אובייקט הגדרות מעודכן. משכו את התיקון והריצו את 11.1 ואז 11.2. לתיקון מיידי באותו Kernel, הריצו `MCP_CONFIG = lab.mcp_config` בתא חדש, ואז הריצו רק את 11.2 כדי להחליף גם את מופע Gradio הישן. אין צורך לאתחל Docker. |

## 10. בדיקה משורת פקודה

מתוך `iceberg_workshop`, באותה סביבה:

```powershell
.\.venv-doris-mcp\Scripts\python.exe -m unittest discover -s tests -p 'test_doris_mcp*.py' -v
.\.venv-doris-mcp\Scripts\python.exe doris_mcp_lab\smoke_test.py --live --fresh-start
```

הבדיקה החיה מפעילה את השרת הרשמי מול Doris אמיתי, מאמתת שתי אצוות ומנקה את משאבי הריצה בסיום. אין להריץ אותה במקביל למחברת חיה באותו בסיס. ללא `--live` מתקבל תכנון בלבד.

בדיקות היחידה משתמשות בנתוני fixture ובתשובות OpenAI מדומות כדי לבדוק את הלקוח בלי חיוב API. בדיקת Docker נפרדת מוכיחה את החיבור לשרת Doris MCP הרשמי. קריאה חיה ל־OpenAI מתבצעת רק לאחר טעינת המפתח ושליחת שאלה במחשב שלכם.

מקורות: [Doris MCP](https://doris.apache.org/docs/4.x/key-features/mcp-server/), [השרת הרשמי](https://github.com/apache/doris-mcp-server), [MCP Python SDK](https://github.com/modelcontextprotocol/python-sdk), [OpenAI Python SDK](https://github.com/openai/openai-python), [Responses function calling](https://developers.openai.com/api/docs/guides/function-calling), [Gradio](https://www.gradio.app/docs/gradio/chatbot), [python-dotenv](https://bbc2.github.io/python-dotenv/).
