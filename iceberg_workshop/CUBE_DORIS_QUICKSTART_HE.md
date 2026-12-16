# מחברת 6 — Cube מעל Doris ו־Polaris

פתחו את [06_cube_doris_semantic_layer_HE.ipynb](06_cube_doris_semantic_layer_HE.ipynb).

**עדכון 16 בדצמבר 2026:** אותה מחברת כוללת צ׳אט Gradio בעברית דרך MCP ו־OpenAI, טעינת `.env`, קטלוג מדדים ללא LLM, בחירת פורטים פנויים ואתחול שירותי המעבדה תוך שמירת volumes. [הוראות העדכון, המפתח והממשק](CUBE_MCP_QUICKSTART_HE.md). ברירת המחדל כעת היא הרצה חיה, והניקוי ידני כדי לאפשר שאלות לאחר Run All.

התרגיל מוסיף **שכבה סמנטית עם מונחים עסקיים בעברית** למעבדת Kafka, Flink, Iceberg ו־Polaris. נגדיר פעם אחת את „מספר אירועים תקינים” ואת „מספר פניות ייחודיות באירועים”, נבקש אותם דרך Cube, ונשווה את התוצאה ל־SQL ישיר ב־Doris ולחישוב Python. נבדוק גם שהמדדים מתעדכנים אחרי אצווה נוספת, בלי להפעיל מחדש את Cube.

Cube משתמש ב־**MySQL driver** כדי להתחבר לממשק MySQL של Doris. זהו ניסוי תאימות מוגדר לגרסאות ולשאילתות שבמעבדה, ולא מחבר Doris ייעודי ורשמי של Cube. אין צורך בחשבון Cube Cloud או ב־Confluent. שליפת המדדים ובדיקת MCP אינן דורשות מפתח ענן; ממשק השפה הטבעית דורש מפתח OpenAI מקומי.

## המבנה שהמחברת מפעילה

```mermaid
flowchart TD
    User["מחברת או יישום"] -->|"מדדים דרך REST"| Cube["Cube: מודל ומילון עסקי"]
    Cube -->|"SQL בפרוטוקול MySQL"| Doris["Doris: מנוע SQL"]
    Kafka["Kafka: אירועים"] --> Flink["Flink: סינון וכתיבה"]
    Flink -->|"קטלוג וקומיט"| Polaris["Polaris: קטלוג Iceberg"]
    Doris -->|"קטלוג ומטא־דאטה"| Polaris
    Flink -->|"כתיבה וקריאת קבצים"| MinIO["MinIO: קובצי Iceberg"]
    Doris -->|"קריאה ישירה של קבצים"| MinIO
```

Cube פונה ל־Doris. Doris פונה ל־Polaris לפתרון הטבלה ולמטא־דאטה, וקורא קבצים ישירות מ־MinIO. הנתונים אינם זורמים דרך Polaris. אין העתקה לטבלת Doris פנימית ואין בתרגיל pre-aggregations של Cube.

| משאב | תצורת המעבדה |
|---|---|
| שירותי בסיס | `polaris_stack`, בפרויקט `ai-polaris-lab` ממחברת 5 |
| פרויקט Cube | `ai-cube-doris-lab`, נפרד מהבסיס |
| רשת משותפת | `ai-polaris-lab_default` |
| Cube REST API מהמחשב | פורט מועדף `14000`; הכתובת המודפסת במחברת היא הקובעת |
| Cube אל Doris מתוך Docker | `doris:9030` |
| Doris מהמחשב | פורטים פנויים נבחרים ומודפסים בתא ההכנה |
| נתוני הריצה | topic ו־namespace חדשים לכל ריצה |
| גרסאות הניסוי | Cube Core `1.8.39`, Doris `4.1.5`; תמונות מקובעות ב־Compose |

רשימת שאר הפורטים נמצאת ב־[מדריך Polaris](POLARIS_QUICKSTART_HE.md). Cube מצטרף לרשת קיימת, אך רץ בפרויקט נפרד, כך שהפעלת הבסיס עם `--remove-orphans` אינה מסירה אותו.

## 1. מעדכנים מ־Git

לפני **הרצה מלאה חדשה**, אם מחברת 5 או ריצה קודמת של מחברת 6 עדיין מפעילה עבודה, הריצו תחילה את תא הניקוי שלה.

אם מחברת 6 כבר פעילה ורוצים לעדכן רק את הצ׳אט והקטלוג, פעלו לפי סעיף 7 ב־[מדריך MCP](CUBE_MCP_QUICKSTART_HE.md): אין צורך לנקות את השירותים או לפרסם שוב אצוות.

מתוך תיקיית המאגר המקומי:

```powershell
git status
git pull --ff-only
cd iceberg_workshop
```

אם יש שינויים מקומיים שמונעים עדכון, שמרו אותם לפני שממשיכים. אין צורך ב־`reset --hard`.

למחשב חדש:

```powershell
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson\iceberg_workshop
```

שמרו את המחברת ואת שתי התיקיות **`polaris_stack` ו־`cube_stack`** יחד. אין צורך להריץ קודם את מחברת 5: מחברת 6 מכינה נתוני ניסוי משלה על שירותי הבסיס.

## 2. בוחרים סביבת Python

אפשר להשתמש ב־`.venv-polaris` שהכנתם למחברת 5. נדרש **Python 3.12 ומעלה**; אין דרישה לגרסת patch מסוימת או לשם kernel מסוים. Docker מריץ את המנועים ואת Cube, ולכן אין צורך ב־PyFlink או ב־Node.js על המחשב המארח.

לסביבה חדשה, מתוך `iceberg_workshop` ב־PowerShell:

```powershell
uv python install 3.12
uv venv --python 3.12 .venv-polaris
uv pip install --python .venv-polaris\Scripts\python.exe -r cube_stack\requirements.txt
.\.venv-polaris\Scripts\python.exe -m ipykernel install --user --name polaris-lab --display-name "Python - Polaris Lab"
```

ב־Cursor או VS Code:

1. פתחו את תיקיית המאגר ואת `iceberg_workshop/06_cube_doris_semantic_layer_HE.ipynb`.
2. לחצו **Select Kernel → Python Environments** ובחרו את `.venv-polaris`.
3. אם הסביבה אינה מופיעה, בחרו ישירות את `iceberg_workshop\.venv-polaris\Scripts\python.exe`.
4. בדקו בתא הראשון את `Kernel executable` ואת גרסת Python.

אפשר גם לפתוח JupyterLab:

```powershell
.\.venv-polaris\Scripts\python.exe -m jupyterlab
```

ב־Linux/macOS הנתיב הוא `.venv-polaris/bin/python`:

```bash
uv python install 3.12
uv venv --python 3.12 .venv-polaris
uv pip install --python .venv-polaris/bin/python -r cube_stack/requirements.txt
.venv-polaris/bin/python -m jupyterlab
```

אין צורך להפעיל `Activate.ps1` או לשנות מדיניות PowerShell.

## 3. מריצים פעם אחת ללא שירותים

לבדיקה מקומית ללא שירותים, שנו במפורש בתא הבקרה:

```python
RUN_LIVE_CUBE = False
```

הפעילו **Restart Kernel and Run All**. תקבלו תכנון, נתונים צפויים, קוד מודל ומונחים עסקיים. תאי השירותים ידפיסו `SKIPPED LIVE`; הדוח יציין שלא בוצעה אינטגרציה חיה.

הצלחה במצב זה מאמתת את הכנת המחברת והחישוב המקומי. היא אינה מוכיחה חיבור ל־Doris, טעינת מודל ב־Cube או כתיבה ל־Iceberg.

## 4. מריצים עם Docker

פתחו Docker Desktop והמתינו למוכנות המנוע. בחרו Linux containers וודאו ש־Compose v2 זמין:

```powershell
docker version
docker compose version
```

הסביבה כוללת Kafka, Flink, Polaris, PostgreSQL, MinIO, Doris ו־Cube. תכננו כ־16 GB זמינים ל־Docker בהתאם למחשב ולשירותים אחרים; זו הערכת תכנון ולא סף שנמדד בכל מחשב. שירות Cube עצמו מוגבל במעבדה ל־1 GB ול־CPU אחד. ההורדה והבנייה הראשונות עשויות להימשך מספר דקות.

בתא הבקרה:

```python
RUN_LIVE_CUBE = True
START_BASE_STACK_AUTOMATICALLY = True
SHOW_DIAGNOSTICS = False
```

אם טרם התחלתם ריצה חיה, הפעילו **Restart Kernel and Run All**, או התקדמו תא אחר תא. אם ריצה חיה כבר התחילה, השתמשו תחילה בתא הניקוי שלה.

המחברת מבצעת לפי הסדר:

1. יוצרת מזהה ריצה, topic ו־namespace חדשים.
2. מפעילה את הבסיס, בודקת זמינות ומגישה משימת Flink.
3. שולחת אצווה ראשונה ומאמתת את הרשומות ב־Flink וב־Doris.
4. מפעילה Cube ומאמתת גישה ל־API באמצעות JWT של המעבדה.
5. קוראת את המונחים בעברית דרך `/meta`.
6. בודקת סכומים, פילוח לפי עדיפות וסינון לעדיפות גבוהה בשלושת מסלולי החישוב.
7. מציגה את ה־SQL שנוצר בפועל על ידי Cube.
8. שולחת אצווה שנייה, ממתינה ל־snapshot חדש וחוזרת על בדיקות המדדים.
9. מוכיחה שמופע Cube נשאר זהה ושהתוצאה המעודכנת מתקבלת עם `cache="no-cache"`.
10. בודקת קריאות MCP, מציגה ממשק שאלות OpenAI ושומרת דוח. השירותים נשארים פעילים עד שתפעילו את תא הניקוי עם `CLEAN_UP_NOW=True`.

במחברת המעודכנת השאירו `START_BASE_STACK_AUTOMATICALLY=True`: תא ההכנה מאתחל את פרויקטי המעבדה ובוחר פורטים לפני יצירת הריצה.

## 5. איזו תוצאה צריך לראות?

| בדיקה | אחרי אצווה 1 | אחרי אצווה 2, במצטבר |
|---|---:|---:|
| הודעות שנשלחו ל־Kafka במצטבר | 5 | 9 |
| אירועים שהתקבלו בטבלת Iceberg | 2 | 5 |
| `TicketEvents.event_count` | 2 | 5 |
| `TicketEvents.ticket_count` | 2 | 4 |
| אירועים בעדיפות `high` | 1 | 3 |
| פניות ייחודיות באירועי `high` | 1 | 3 |

בטבלה נשמרת **היסטוריית אירועים מסוננת**: סטטוסים `open` ו־`assigned`, מזהים תקינים ועדיפויות מוכרות. אין כאן טבלת מצב עדכני; אירועי סגירה אינם נכנסים אליה. פנייה `101` מופיעה בשני אירועים, ולכן 5 אירועים מייצגים 4 פניות ייחודיות.

גם סכום הפניות הייחודיות בקבוצות עדיפות הוא 5, כי פנייה `101` שייכת ל־`low` באירוע אחד ול־`high` באחר. את הסך הכול מבקשים ללא פילוח; לא מסכמים ספירות ייחודיות של קבוצות חופפות.

דוח helper שהשלים את כל הבדיקות יכיל `LIVE_CUBE_INTEGRATION_VERIFIED`. דוח המחברת יכיל `LIVE_CUBE_DORIS_NOTEBOOK_CHECKS_PASSED` רק אחרי שכל שלבי החובה הושלמו. תוצאות ריצה נשמרות ב־`outputs/notebook06_<run_id>/`.

## 6. המונחים הארגוניים בעברית

| מזהה API קבוע | `title` שמוגדר במודל |
|---|---|
| `TicketEvents` | אירועי פניות שירות |
| `TicketEvents.event_count` | מספר אירועים תקינים |
| `TicketEvents.ticket_count` | מספר פניות ייחודיות באירועים |
| `TicketEvents.priority` | עדיפות בעת האירוע |
| `TicketEvents.status` | סטטוס בעת האירוע |

הגדרות אלו ותיאורי המשמעות נמצאים ב־[ticket_events.js](cube_stack/conf/model/ticket_events.js). ה־`title` הוא שם תצוגה; ה־`description` מסביר את המונח; ה־`sql` וה־`type` קובעים את החישוב. המחברת קוראת אותם מה־API בפועל ומציגה את המילון.

האחידות מתקבלת כשצרכני הנתונים פונים למודל המשותף. יישום שעוקף את Cube ומגדיר SQL משלו עדיין יכול לחשב מדד אחר. סעיף 14 במחברת מוסיף ממשק שפה טבעית שמפעיל OpenAI ואת כלי MCP מעל המודל. פירוט והרצה ב־[מדריך MCP](CUBE_MCP_QUICKSTART_HE.md).

## 7. תקלות נפוצות

| סימפטום | מה לבדוק ולעשות |
|---|---|
| `No module named cube_stack` | פתחו את כל המאגר; שתי תיקיות ה־stack חייבות להיות ליד המחברת. הריצו מחדש מהתא הראשון. |
| `port is already allocated` | תא ההכנה בוחר פורטים פנויים. אם שירות אחר תפס פורט לאחר הבדיקה, נקו והתחילו ריצה חדשה. |
| הודעה שחסרים שני Flink slots | נקו את המשימה ממחברת 5 או מריצה קודמת. המעבדה אינה מבטלת אוטומטית משימות של ריצה אחרת. |
| הודעה שריצה אחרת מחזיקה את Cube | הריצו את תא הניקוי של הריצה הקודמת. אין להריץ שתי מחברות 6 במקביל באותו פרויקט Cube. |
| HTTP 403 בפתיחת `/meta` בדפדפן | ה־API דורש JWT. בקשה ללא Authorization אמורה להידחות; המחברת יוצרת את טוקן המעבדה בעצמה. |
| Cube אינו מתחבר ל־Doris | בדקו ששניהם ברשת `ai-polaris-lab_default`, ושכתובת החיבור היא `doris:9030`. `localhost` בתוך Cube מציין את Cube עצמו. |
| המדדים נשארים 2 אחרי אצווה 2 | בדקו קודם את `compare_base`, snapshot חדש ורשומות ב־Doris; אחרי כן את `cache="no-cache"` ואת פלט Cube. |
| ניסיון לשלוח אצווה שוב נחסם | מנגנון ההגנה מונע כפילויות. נקו והתחילו ריצה חדשה במקום לעקוף את המעקב. |
| החיבור או מודל Cube נכשל | הפעילו `SHOW_DIAGNOSTICS=True` בתא האבחון ושמרו את הלוגים לפני ניקוי. אין לאתחל kernel לפני איסוף הראיות. |

לשינוי פורט Cube, הוסיפו בתחילת המחברת, **לפני יצירת `lab`**, למשל:

```python
import os
os.environ["CUBE_LAB_API_PORT"] = "14001"
```

מנקים קודם ריצה פעילה, ואז מתחילים ריצה חדשה עם הפורט החדש. אין לשנות את כתובת Doris הפנימית בגלל שינוי פורט Cube במחשב.

## 8. ניקוי והרצה חוזרת

תא הניקוי מפסיק את פרויקט Cube של הריצה, מבטל את משימת Flink שלה וסוגר sessions. הוא **משאיר את שירותי הבסיס ואת ה־volumes**. משתמש Doris שנוצר לריצה נשמר עם הרשאת SELECT לטבלת אותה ריצה בלבד.

תא הניקוי כבוי כברירת מחדל: `CLEAN_UP_NOW=False`. בסיום השאלות שנו באותו תא ל־`True` והריצו אותו. לאחר מכן התחילו ריצה חדשה כדי לשלוח שוב את האצוות.

אם ה־kernel כבר נסגר ואינכם יכולים להפעיל את הניקוי שלו, אפשר לעצור ידנית את **שתי מעבדות ה־Docker המקומיות**, מתוך `iceberg_workshop`, בתנאי שאף תלמיד או מחברת אחרת אינם משתמשים בהן כעת:

```powershell
docker compose -f cube_stack/compose.yaml down
docker compose -f polaris_stack/compose.yaml down --remove-orphans
```

העצירה הידנית משפיעה על כל המשימות באותו בסיס, ולכן השתמשו בה רק כשאין ריצה אחרת שצריך לשמור פעילה. **אל תוסיפו `-v`**; אין צורך למחוק volumes. לאחר מכן הפעילו את המחברת מההתחלה, עם הפעלה אוטומטית של הבסיס.

## 9. בדיקה משורת פקודה והיקף הכיסוי

המסלול המקביל למחברת, מתוך `iceberg_workshop` ובאותה סביבת Python:

```powershell
.\.venv-polaris\Scripts\python.exe cube_stack\smoke_test.py --live --fresh-start --mcp
```

בלי `--live` מתקבל תכנון בלבד. הבדיקה החיה מנקה את משאביה בסיום, גם אם מתרחש כשל. אין להפעיל אותה במקביל למחברת חיה באותו stack.

בדיקות המעבדה מכסות מדדים, פילוח, סינון, SQL שנוצר, מונחים בעברית, אימות API ורעננות בשתי אצוות. הן אינן טענה לתמיכה בכל פונקציות MySQL ב־Doris או בדיקה של BI, SQL API של Cube, joins, pre-aggregations, הרשאות לקוחות עסקיים או עומסים. פרטי הגישה בקובצי המעבדה הם פרטי דוגמה מקומיים, ופורט ה־API קשור ל־`127.0.0.1`.

מקורות: [Cube MySQL driver](https://docs.cube.dev/admin/connect-to-data/data-sources/mysql), [Cube measures](https://docs.cube.dev/reference/data-modeling/measures), [Doris Iceberg REST Catalog](https://doris.apache.org/docs/4.x/lakehouse/metastores/iceberg-rest/).
