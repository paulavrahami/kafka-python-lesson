# מחברת 10 — Superset מעל Cube, Doris ו־Polaris

פתחו את [10_superset_cube_dashboard_HE.ipynb](10_superset_cube_dashboard_HE.ipynb).

**עדכון מספור:** מחברת Superset, שהייתה מספר 09, היא כעת **10**. מחברת Ontop היא **09**. עדכנו את המאגר ופתחו את הקובץ בשם החדש; קובצי ראיות היסטוריים שומרים את מספרם המקורי.

המחברת מוסיפה **דשבורד Apache Superset המבוסס על המדדים הארגוניים של Cube**. היא מקימה חיבור, Dataset, שני כרטיסי מדדים, טבלת פילוח וטבלה מסוננת לעדיפות גבוהה; משווה את נתוני התרשימים ל־Cube, ל־Doris ול־Python; ומוודאת שהם מתעדכנים אחרי אצוות אירועים נוספת.

המחברת עצמאית להרצה. היא משתמשת בקוד ובשירותי הבסיס ממחברות 5–6, ויוצרת topic, namespace וטבלת ניסוי חדשים. אין צורך להריץ קודם את המחברות הקודמות או לפתוח חשבון ענן. יש צורך להוריד את **כל המאגר**, כולל שלוש תיקיות השירותים.

## מהו החיבור?

| חיבור | פרוטוקול | משמעות |
|---|---|---|
| Superset אל Cube | PostgreSQL SQL API | בקשת מדדים עם `MEASURE(...)` ופילוח |
| Cube אל Doris | MySQL protocol | הרצת SQL שנוצר מהמודל הסמנטי |
| Doris אל Polaris | Iceberg REST Catalog | פתרון שם הטבלה ומטא־דאטה |
| Doris אל MinIO | גישה ישירה לאחסון | קריאת קובצי Iceberg |
| המחברת אל Cube | REST API | קריאת מילון המונחים ואימות עצמאי |

הפרוטוקולים השונים משרתים חיבורים שונים. ב־Superset בוחרים PostgreSQL כדי להתחבר ל־Cube. מחבר MySQL של Cube פועל בצד של Doris; זהו נתיב תאימות שנבדק עבור שאילתות המעבדה, ולא מחבר Doris ייעודי של Cube.

Cube מחזיק את נוסחאות המדדים. קוד ההקמה מעתיק את כותרות התצוגה והתיאורים בעברית מה־REST metadata של Cube אל אובייקטי Superset. אין הסתמכות על העברה אוטומטית של הכותרות דרך introspection של PostgreSQL.

## 1. מעדכנים את הפרויקט

אם מחברת 5 או 6 עדיין מפעילה משימת Flink, הריצו תחילה את תא הניקוי שלה. מתוך תיקיית המאגר:

```powershell
git status
git pull --ff-only
cd iceberg_workshop
```

שמרו שינויים מקומיים לפני עדכון אם Git מצביע על התנגשות. אין צורך ב־`reset --hard`.

להתקנה חדשה:

```powershell
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson\iceberg_workshop
```

המבנה הנדרש:

| קובץ או תיקייה | תפקיד |
|---|---|
| `10_superset_cube_dashboard_HE.ipynb` | המחברת החדשה |
| `superset_stack/` | Superset, ממשק SQL של Cube וקוד הדשבורד |
| `cube_stack/` | המודל הסמנטי ובדיקות Cube |
| `polaris_stack/` | Kafka, Flink, Polaris, MinIO ו־Doris |

## 2. סביבת Python ובחירת kernel

אפשר להשתמש ב־`.venv-polaris` ממחברת 5. נדרש Python 3.12 ומעלה. אין צורך ב־Node.js, ב־PyFlink או ב־driver PostgreSQL על המחשב המארח; השירותים וה־driver של Superset פועלים בקונטיינרים.

לסביבה חדשה, מתוך `iceberg_workshop` ב־PowerShell:

```powershell
uv python install 3.12
uv venv --python 3.12 .venv-polaris
uv pip install --python .venv-polaris\Scripts\python.exe -r polaris_stack\requirements.txt
.\.venv-polaris\Scripts\python.exe -m ipykernel install --user --name polaris-lab --display-name "Python - Polaris Lab"
```

ב־Cursor או ב־VS Code פתחו את המחברת, לחצו **Select Kernel**, ובחרו את סביבת `.venv-polaris`. אם היא אינה מופיעה, בחרו את `iceberg_workshop\.venv-polaris\Scripts\python.exe` ישירות. התא הראשון מציג את נתיב ה־kernel ואת הגרסה.

אפשר גם לפתוח JupyterLab:

```powershell
.\.venv-polaris\Scripts\python.exe -m jupyterlab
```

ב־Linux/macOS נתיב המפרש הוא `.venv-polaris/bin/python`.

## 3. הרצה מקומית ללא שירותים

השאירו:

```python
RUN_LIVE_SUPERSET = False
```

הפעילו **Restart Kernel and Run All**. תקבלו הסבר על הארכיטקטורה, מודל Cube, שאילתות לדוגמה ותוצאות צפויות. תאי השירותים ידפיסו `SKIPPED LIVE`.

מצב זה אינו פונה לרשת ואינו מפעיל Docker. הוא אינו מוכיח שנוצר דשבורד או שנבדק חיבור לשירות.

## 4. הרצה חיה

פתחו Docker Desktop והמתינו למוכנות. בחרו Linux containers וודאו ש־Compose v2 זמין:

```powershell
docker version
docker compose version
```

בתא הבקרה של המחברת:

```python
RUN_LIVE_SUPERSET = True
START_BASE_STACK_AUTOMATICALLY = True
```

הריצו את התאים לפי הסדר. ההפעלה הראשונה מורידה ובונה מספר תמונות; המידע על השלב הנוכחי נכתב למסך וללוגים. תכננו כ־16 GB זמינים ל־Docker ומקום פנוי לתמונות ולנתונים; זוהי הערכת תכנון, והתוצאה תלויה גם בשירותים אחרים במחשב.

אם שירותי הבסיס כבר פעילים ואינם מחזיקים משימת ניסוי קודמת, אפשר לבחור `START_BASE_STACK_AUTOMATICALLY=False`. עדיין יתבצעו בדיקות המוכנות ויצירת משאבי הריצה.

סדר העבודה:

1. הכנת הבסיס וטבלת Iceberg ייחודית לריצה.
2. שליחת אצווה ראשונה ל־Kafka ואימות הרשומות ב־Flink וב־Doris.
3. הפעלת Cube עם REST ו־PostgreSQL SQL API.
4. בניית Superset עם driver PostgreSQL, אתחול וכניסה ל־API.
5. בדיקת חיבור SQL ויצירת החיבור, ה־Dataset, המדדים, התרשימים והדשבורד.
6. בדיקת נתוני התרשימים מול Cube, Doris וחישוב Python.
7. שליחת אצווה שנייה, המתנה ל־snapshot חדש ובדיקה חוזרת של אותם תרשימים.
8. השארת הדשבורד פעיל לעיון בדפדפן, עד להפעלת תא הניקוי.

## 5. כתובת Superset וכניסה

ברירת המחדל היא **http://127.0.0.1:18088**. תא יצירת הדשבורד מדפיס גם קישור ישיר לדשבורד של הריצה.

| פריט | ערך של המעבדה המקומית |
|---|---|
| שם משתמש | `admin` |
| סיסמת הדגמה | `superset-local-demo` |
| Cube REST במחברת 10 | `http://127.0.0.1:14001` |
| Cube PostgreSQL מהמחשב | `127.0.0.1:15432` |
| Cube מתוך Superset | `cube-superset:15432` |
| פרויקט Compose | `ai-superset-cube-lab` |

הפורטים קשורים ל־`127.0.0.1`. פרטי הגישה הם פרטי הדגמה ציבוריים למחשב המקומי, ואינם תצורת פריסה ארגונית.

ה־Dataset מחובר ב־SQLAlchemy באמצעות PostgreSQL ו־psycopg2. פרטי החיבור המדויקים נמצאים בקוד `superset_stack`. `localhost` בתוך קונטיינר מציין את אותו קונטיינר, ולכן שם השירות `cube-superset` נדרש בחיבור מתוך Superset.

## 6. מה צריך להופיע בדשבורד?

| מדד | אחרי אצווה 1 | אחרי אצווה 2, במצטבר |
|---|---:|---:|
| מספר אירועים תקינים | 2 | 5 |
| מספר פניות ייחודיות באירועים | 2 | 4 |

הפילוח הסופי לפי עדיפות:

| עדיפות בעת האירוע | אירועים | פניות ייחודיות בקבוצה |
|---|---:|---:|
| high | 3 | 3 |
| low | 1 | 1 |
| medium | 1 | 1 |

המדדים ב־Superset מפנים ל־Cube:

```sql
MEASURE(event_count)
MEASURE(ticket_count)
```

פנייה 101 מופיעה גם ב־low וגם ב־high. לכן סכום הספירות הייחודיות בקבוצות הוא 5, ואילו הספירה הייחודית הכוללת היא 4. **כרטיס הסיכום שואל את Cube ללא קיבוץ; הוא אינו מסכם את שורות הפילוח.**

מקור הנתונים מייצג אירועים שהתקבלו לאחר סינון. הוא אינו מציג את המצב האחרון של כל פנייה, ואין לפרש את המדד כ„פניות פתוחות כעת”.

## 7. מה נבדק ומהו אישור הצלחה?

ה־helper קורא את נתוני **התרשימים השמורים בפועל** דרך Superset, דורש את המדדים הנכונים ומבצע השוואה לערכים שנקראים מ־Cube REST ומ־Doris. ההשוואה המקומית מחשבת את הערכים מנתוני הניסוי.

אחרי אצווה 2 נדרש snapshot חדש של Iceberg ואותו מופע Cube. בקשת התרשימים מתבצעת לפני בקשת ההשוואה ל־Cube REST, כדי שבדיקת הרעננות לא תסתמך על רענון מוקדם של המטמון דרך REST. התרגיל משתמש בקריאות רעננות מפורשות; הוא אינו מודד SLA של רענון אוטומטי.

הדוח מציין `LIVE_SUPERSET_CUBE_INTEGRATION_VERIFIED` רק לאחר השלמת כל הבדיקות החיות. מצב מקומי או ריצה שנכשלה אינם מקבלים סטטוס זה. תיקיית הראיות מודפסת במחברת; היא כוללת את מזהה הריצה, השאילתות ותוצאות ההשוואה.

בדיקת ה־API אינה בדיקת פיקסלים של התצוגה. פתחו את הדשבורד בדפדפן ובדקו את התוויות ואת התרשימים במסגרת התרגיל.

כל ריצה יוצרת דשבורד חדש. דשבורדים קודמים נשמרים במאגר המטא־דאטה המקומי, אך החיבור שלהם מצביע למודל Cube הפעיל כעת; הם אינם עותקים היסטוריים קפואים של הנתונים. קובצי הראיות של כל ריצה הם תיעוד תוצאותיה בזמן הבדיקה.

## 8. פתרון תקלות

| תופעה | פעולה |
|---|---|
| `No module named superset_stack` | פתחו את כל המאגר, עדכנו אותו והריצו מהתא הראשון. |
| אין שני Flink slots פנויים | הפעילו את תא הניקוי של המחברת הקודמת. אין לבטל משימה של משתמש אחר. |
| פורט `18088`, `14001` או `15432` תפוס | סיימו את המעבדה הקודמת או את התהליך שמשתמש בפורט; נקו לפני ניסיון חוזר. |
| `psycopg2` חסר בתוך Superset | ודאו שנבנתה תמונת `superset_stack`; תמונת הבסיס הרזה אינה מספיקה לבדה. |
| Cube אינו נגיש מתוך Superset | בדקו שימוש ב־`cube-superset:15432`, רשת משותפת והפעלת SQL API. |
| שגיאת aggregation על מדד | השתמשו במדדי ה־Dataset עם `MEASURE(...)`; בדקו שלא נבחרה נוסחת SUM שרירותית. |
| נתוני האצווה השנייה לא התעדכנו | בדקו snapshot, רענון הטבלה ב־Doris, מדיניות cache ב־Cube ובקשת התרשים ב־Superset. |
| כותרת עברית לא מופיעה | בדקו את `/meta` של Cube ואת verbose name/description של המדד ב־Dataset. |
| תא חי נכשל | הפעילו את תא האבחון עם `SHOW_DIAGNOSTICS=True`, שמרו את הלוגים ורק אחר כך נקו. |
| ניסיון לפרסם אצווה כפולה נחסם | נקו והתחילו ריצה חדשה; אין לעקוף את המעקב אחר פרסום האצוות. |

## 9. ניקוי

הדשבורד נשאר פעיל בסיום המחברת כדי שתוכלו לעיין בו. בסיום העבודה, בתא האחרון:

```python
CLEANUP_NOW = True
```

הריצו את התא. הוא עוצר את פרויקט Superset/Cube של הריצה ואת משימת Flink שלה, ומשאיר את בסיס Polaris ואת ה־volumes.

אם ה־kernel נסגר בלי ניקוי, ורק אתם משתמשים במעבדה המקומית, אפשר לעצור ידנית את פרויקטי המעבדה מתוך `iceberg_workshop`:

```powershell
docker compose -f superset_stack/compose.yaml down
docker compose -f polaris_stack/compose.yaml down --remove-orphans
```

עצירת פרויקט הבסיס משפיעה על כל משימותיו. השתמשו בה רק כשאין עבודה אחרת לשמור. **אין להוסיף `-v`** לצורך חזרה רגילה על התרגיל.

## 10. בדיקה משורת פקודה

מתוך `iceberg_workshop`:

```powershell
.\.venv-polaris\Scripts\python.exe superset_stack\smoke_test.py --live
```

בלי `--live` מתקבל תכנון בלבד. בניגוד למחברת, בדיקת שורת הפקודה מנקה את שירותי הריצה בסיום, גם אם נכשל שלב, כדי להתאים להרצת CI. אין להריץ אותה במקביל למחברת חיה באותו stack.

## הרצה חיה מאומתת — 12 בדצמבר 2026

[הרצת GitHub Actions שהסתיימה בהצלחה](https://github.com/paulavrahami/kafka-python-lesson/actions/runs/48992297267) בדקה את הקוד ב־commit `7d2e9213df50e33cc0e4dbd493237b8ef61d8b58`.

נוצרו בפועל חיבור ל־Cube, Dataset, דשבורד וארבעה תרשימים שמורים. נתוני התרשימים השתנו מ־2 אירועים ו־2 פניות ייחודיות ל־5 אירועים ו־4 פניות ייחודיות. הסינון והפילוח תאמו ל־Cube REST, ל־SQL ישיר ב־Doris ול־Python. נבדקו גם התחברות ל־SQL API, דחיית סיסמה שגויה, הכותרות בעברית, snapshot חדש ואותו מופע Cube. 39 בדיקות הקוד עברו.

הסטטוס שהתקבל הוא `LIVE_SUPERSET_CUBE_INTEGRATION_VERIFIED`. [תוצאות האימות ההיסטוריות, כשהמחברת הייתה מספר 09, כולל SQL וערכי התרשימים](validation/09_superset_cube_dashboard_HE.json), נשמרו לצד המחברת. מזהי snapshot נשמרו בתיעוד כמחרוזות כדי לשמר את כל הספרות גם בקריאה דרך JavaScript.

הסביבה שנבדקה הייתה סביבת CI זמנית, והקונטיינרים שלה נעצרו בסיום. להרצה במחשב שלכם פעלו לפי השלבים במדריך. בדיקת הדשבורד הייתה דרך ה־API; עיון חזותי בדפדפן נשאר חלק מהתרגיל.

## מקורות

- [Cube Core SQL API](https://docs.cube.dev/reference/core-data-apis/sql-api).
- [Cube: MEASURE וסמנטיקת שאילתות](https://docs.cube.dev/reference/core-data-apis/sql-api/query-format).
- [Superset: חיבור PostgreSQL](https://superset.apache.org/user-docs/databases/supported/postgresql/).
- [Superset: תמונות Docker והתקנת drivers](https://superset.apache.org/admin-docs/installation/docker-builds/).
- [מחברת 6 — Cube מעל Doris](06_cube_doris_semantic_layer_HE.ipynb).
- [מחברת 5 — Polaris והטבלה המשותפת](05_polaris_multi_engine_HE.ipynb).
