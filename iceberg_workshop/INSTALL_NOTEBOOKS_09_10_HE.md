# התקנת מחברות 09 ו־10 והרצתן ב־Windows

המדריך מיועד לגרסה המשולבת בענף `main` של [מאגר הקורס](https://github.com/paulavrahami/kafka-python-lesson). הפקודות מיועדות ל־PowerShell. הנתיב בדוגמאות הוא הנתיב שבו הותקן הפרויקט אצל פאול; במחשב אחר יש להתאים את תחילת הנתיב.

## 1. מה מתקינים ומה פותחים?

| מחברת | הקובץ | התוצר |
|---|---|---|
| 09 — Ontop | [09_ontop_doris_virtual_graph_HE.ipynb](09_ontop_doris_virtual_graph_HE.ipynb) | גרף ידע וירטואלי, שאילתות SPARQL מעל Doris ו־Iceberg, והרחבת שאלות בעברית דרך Gradio |
| 10 — Superset/Cube | [10_superset_cube_dashboard_HE.ipynb](10_superset_cube_dashboard_HE.ipynb) | דשבורד Superset הנשען על המדדים של Cube, עם בדיקת עדכון נתונים |

כל מחברת יכולה להקים את סביבת הניסוי שלה. אין חובה להריץ קודם את מחברות 06–08 או את המחברת השנייה. יש להוריד את **כל המאגר**: המחברות מייבאות קוד מתיקיות `ontop_bank_poc`,‏ `superset_stack`,‏ `cube_stack`,‏ `cube_bank_lab` ו־`polaris_stack`.

להרצה הראשונה מומלץ לעבוד עם **מחברת חיה אחת בכל פעם** ולנקות אותה לפני המעבר לאחרת. מחברת 10 משתמשת בפורטים קבועים ובבסיס Polaris משותף; מחברת 09 בוחרת פורטים זמינים לסביבת הבנק שלה. שתיהן מפעילות שירותים רבים וצורכות משאבים.

## 2. כלים במחשב

| כלי | למי הוא נדרש? | בדיקה ב־PowerShell |
|---|---|---|
| [Git for Windows](https://git-scm.com/install/windows) | עדכון המאגר | `git --version` |
| [uv](https://docs.astral.sh/uv/getting-started/installation/) | התקנת Python והחבילות | `uv --version` |
| Python 3.12 או 3.13 | שתי המחברות; הפקודות להלן משתמשות ב־3.13.12, בהתאם לפרויקט הקורס | בדיקת גרסת ה־kernel בסעיף 4 |
| [Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/) עם Linux containers על amd64 ו־Compose v2 | הרצה חיה של שתי המחברות | `docker info` ו־`docker compose version` |
| JDK 21 או 25, כולל `javac` | הרצה חיה של **מחברת 09 בלבד** | `java -version` ו־`javac -version` |
| Cursor או VS Code עם תמיכה ב־Jupyter, או JupyterLab | פתיחת המחברות | בחירת ה־kernel בסעיף 5 |

אם `uv` עדיין אינו מותקן, אפשר להתקינו לפי התיעוד הרשמי באמצעות:

```powershell
winget install --id=astral-sh.uv -e
```

לאחר ההתקנה פתחו טרמינל חדש ובדקו `uv --version`.

**אם כבר מותקנת Java 25, אפשר להמשיך איתה.** גם `java` וגם `javac` חייבים להיות מאותה גרסה ראשית: שתיהן 21 או שתיהן 25. למתקינים JDK חדש ניתן להשתמש, למשל, ב־[Temurin JDK 21](https://adoptium.net/temurin/releases/?version=21). לאחר התקנת Java או שינוי `PATH`, סגרו ופתחו מחדש את הטרמינל ואת Cursor/VS Code.

למחברת 10 אין צורך להתקין Java, Node.js, PyFlink או driver PostgreSQL במחשב המארח; הרכיבים הרלוונטיים פועלים בקונטיינרים. מפתח OpenAI נדרש רק אם מפעילים את הרחבת השפה הטבעית במחברת 09.

## 3. עדכון המאגר הקיים

אם מעבדה קודמת עדיין רצה, סיימו אותה באמצעות תא הניקוי שלה לפני העדכון. פתחו PowerShell:

```powershell
cd C:\Users\paula\projects\kafka-python-lesson
git status
```

אם מופיעים שינויים מקומיים שברצונכם לשמור, שמרו אותם לפני המעבר לענף אחר. כאשר ניתן לעדכן:

```powershell
git fetch origin
git switch main
git pull --ff-only
git log -1 --oneline
Test-Path .\iceberg_workshop\09_ontop_doris_virtual_graph_HE.ipynb
Test-Path .\iceberg_workshop\10_superset_cube_dashboard_HE.ipynb
```

שתי בדיקות `Test-Path` צריכות להחזיר `True`. אם Git מדווח על התנגשות או על ענף שהתפצל, פתרו זאת לפני ההמשך ושמרו את השינויים המקומיים.

להתקנה חדשה, במקום הפקודות לעדכון עותק קיים:

```powershell
cd C:\Users\paula\projects
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson
```

מי שמוריד ZIP צריך לבחור את `main`, לחלץ את **כל המאגר** ולפתוח את התיקייה המלאה בעורך. קובץ `ipynb` יחיד אינו מספיק להפעלה.

## 4. סביבת Python משותפת לשתי המחברות

מתוך שורש המאגר:

```powershell
cd iceberg_workshop
```

אם כבר קיימת כאן סביבת `.venv` עם Python 3.12 או 3.13, אפשר להשתמש בה. הפקודות הבאות יוצרות סביבה רק אם אינה קיימת:

```powershell
if (-not (Test-Path ".\.venv\Scripts\python.exe")) {
    uv python install 3.13.12
    uv venv --python 3.13.12 .venv
}
& ".\.venv\Scripts\python.exe" --version
```

המשיכו כאשר מופיעה גרסת Python 3.12 או 3.13. אם הסביבה הקיימת משתמשת בגרסה אחרת, בחרו או צרו סביבה נתמכת לפני התקנת התלויות.

להתקנת שתי המחברות **כולל Gradio למחברת 09**:

```powershell
uv pip install --python ".\.venv\Scripts\python.exe" -r ".\ontop_bank_poc\chat_requirements.txt"
& ".\.venv\Scripts\python.exe" -m ipykernel install --user --name ai-engineering-09-10 --display-name "Python - AI Engineering 09-10"
```

קובץ הדרישות של הצ׳אט כולל גם את דרישות הבסיס של Ontop, שמפנות לדרישות Jupyter של Polaris. לכן ההתקנה הזו מספקת גם את סביבת ה־Python של מחברת 10. המדריך הזה אינו מתקין את כל התלויות של מחברות אחרות בקורס.

למסלול SPARQL הבסיסי של 09 ולמחברת 10, בלי Gradio, אפשר להתקין במקום זאת:

```powershell
uv pip install --python ".\.venv\Scripts\python.exe" -r ".\ontop_bank_poc\requirements.txt"
```

אחרי כל התקנת חבילות או עדכון קוד העזר, הפעילו **Restart Kernel** במחברת.

## 5. בחירת ה־kernel הנכון

ב־Cursor/VS Code פתחו את המחברת, לחצו **Select Kernel** ובחרו `Python - AI Engineering 09-10`. אם השם אינו מופיע, בחרו ישירות את:

```text
C:\Users\paula\projects\kafka-python-lesson\iceberg_workshop\.venv\Scripts\python.exe
```

שימו לב: זו הסביבה **בתוך `iceberg_workshop`**. בתא ההתחלה מופיע נתיב ה־Python בפועל. אפשר לבדוק אותו גם בתא:

```python
import sys
print(sys.executable)
print(sys.version)
```

הפקודות בסעיף 4 מתקינות חבילות למפרש מפורש; אין צורך להפעיל `Activate.ps1` או לשנות מדיניות הרצה של PowerShell. אם מעדיפים JupyterLab, הריצו מתוך `iceberg_workshop`:

```powershell
& ".\.venv\Scripts\python.exe" -m jupyterlab
```

## 6. הכנת Docker להרצה חיה

פתחו Docker Desktop והמתינו שה־Engine יהיה מוכן. בדקו:

```powershell
docker info
docker compose version
```

יש לבחור **Linux containers**, ולא Windows containers. אם `docker info` נתקע או מחזיר HTTP 500, פתרו תחילה את מצב Docker Desktop לפני הרצת תאי ההכנה.

תכננו כ־16 GB זמינים ל־Docker ומקום פנוי לתמונות ולנתונים. זו הערכת תכנון מהמעבדה, והצריכה בפועל תלויה בשירותים נוספים במחשב. ההורדה והבנייה הראשונות עשויות להימשך מספר דקות.

Doris דורש `vm.max_map_count=2000000` במכונת ה־Linux שמריצה את Docker. ב־Docker Desktop עם WSL2 בדקו:

```powershell
wsl -d docker-desktop -u root -- sysctl vm.max_map_count
```

אם הערך נמוך יותר, הגדירו אותו:

```powershell
wsl -d docker-desktop -u root -- sysctl -w vm.max_map_count=2000000
```

ייתכן שיידרש להגדירו שוב אחרי הפעלה מחדש. אם ההפצה `docker-desktop` אינה קיימת, בדקו את תצורת Docker Desktop; פקודות אלו מיועדות ל־WSL2.

למחברת 09 בדקו בנוסף:

```powershell
java -version
javac -version
```

תא `ontop_lab.prerequisites()` מציג את הדרישות והאבחון מתוך ה־kernel עצמו. המשיכו להתקנת ה־runtime רק כאשר מתקבל `PREREQUISITES_READY`.

## 7. מחברת 09 — Ontop עם או בלי Gradio

פתחו [09_ontop_doris_virtual_graph_HE.ipynb](09_ontop_doris_virtual_graph_HE.ipynb). ברירות המחדל הן מצב לימוד:

```python
RUN_LIVE_ONTOP = False
ENABLE_NATURAL_LANGUAGE = False
LAUNCH_GRADIO = False
```

במצב זה ניתן לקרוא ולהריץ את ההסברים, והשלבים החיים מסומנים `OFFLINE_SKIPPED`. זו אינה בדיקה של חיבור Docker חי.

### להרצה חיה של השאילתות והבדיקות

לאחר ניקוי הריצה הקודמת ו־Restart Kernel, הגדירו בתא הפרמטרים:

```python
RUN_LIVE_ONTOP = True
ENABLE_NATURAL_LANGUAGE = False
LAUNCH_GRADIO = False
BUILD_RUNTIME = True
BUILD_STACK = True
```

הריצו מלמעלה למטה. המחברת בודקת דרישות, מתקינה את runtime המתאים, מכינה את שש טבלאות הבנק, מפעילה Ontop, מריצה שאילתות ומציגה את ה־SQL שנוצר. בהמשך נבדקות הסקה ושאילתות אחרי הוספת פיקדון למקור.

**במסלול ללא Gradio, Run All מגיע גם לתא הניקוי וסוגר את נקודת הגישה.** כדי לשאול עוד שאילתות ידניות, עצרו לפני תא הניקוי והריצו אותו בסיום.

### להפעלת שאלות בעברית דרך Gradio

התקינו את `chat_requirements.txt` לפי סעיף 4. בקובץ `.env` המקומי בתוך `iceberg_workshop` הוסיפו או עדכנו את השורה הבאה עם המפתח האישי שלכם, תוך שמירת שאר ההגדרות בקובץ:

```dotenv
OPENAI_API_KEY=YOUR_PERSONAL_API_KEY
```

`YOUR_PERSONAL_API_KEY` הוא מציין מקום שיש להחליף מקומית. אפשר להגדיר גם `OPENAI_MODEL` לפי המודל שבשימושכם. אין להעלות את `.env` ל־Git או להדפיס את המפתח במחברת. משתנה תהליך לא ריק קודם לערך שב־`iceberg_workshop/.env`, וזה קודם לערך ב־`.env` בשורש המאגר; תא ההגדרות מציג רק את המקור והזמינות, ללא המפתח.

בתחילת ריצה חדשה הגדירו:

```python
RUN_LIVE_ONTOP = True
ENABLE_NATURAL_LANGUAGE = True
LAUNCH_GRADIO = True
BUILD_RUNTIME = True
BUILD_STACK = True
```

הריצו לפי הסדר עד תאי ההרחבה. תא Gradio נמצא אחרי תרגילי SPARQL והשינוי החי במקור. הוא מציג ממשק במחברת ומדפיס כתובת `localhost`; פתחו את הכתובת שהתקבלה בפועל והשאירו את ה־kernel פעיל. גם כתובת ה־SPARQL של Ontop מודפסת במחברת — אין להניח מראש פורט קבוע.

שאלות לדוגמה:

- מי הלקוחות, נציגי השירות ומנהלי הסניפים שלהם?
- מה סך יתרות הפיקדונות בכל סניף בתאריך 15.12.2026 ובמטבע ILS?
- כמה אירועי שירות וכמה פניות ייחודיות יש בכל סניף?

השאלה והקטלוג, ובהמשך שורות התוצאה, נשלחים ל־OpenAI. נתוני המעבדה סינתטיים. הממשק מציג תשובות על בסיס Ontop חי; הרשאות Cube של מחברת 08 אינן חלות אוטומטית במסלול הזה.

### מה מציין הצלחה?

הדוח של הריצה מציין `LIVE_VIRTUAL_GRAPH_VERIFIED` אחרי 10 השוואות SPARQL/SQL, שלוש בדיקות הסקה ושינוי מקור אחד. לאחר הוספת הפיקדון שבתרגיל, יתרת הפיקדונות בסניף 101 היא `20,123.45 ILS`, ומספר המוצרים הפיננסיים הוא 9. פלט הריצה שלכם הוא הקובע.

### ניקוי מחברת 09

כאשר Gradio פעיל, תא הניקוי משאיר את המעבדה פתוחה כל עוד `CLEANUP_NOW = False`. בסיום השיחה, שנו **בתא הניקוי**:

```python
CLEANUP_NOW = True
```

הריצו את התא. הוא סוגר את Gradio ומנקה את משאבי המעבדה שבבעלות הריצה. אחרי ניקוי נדרש **Restart Kernel וריצה חדשה**; אין להפעיל שוב `start()` על אותו אובייקט שנסגר. לפני הרצת צ׳אט חדשה החזירו את שורת הניקוי ל־`CLEANUP_NOW = False`.

## 8. מחברת 10 — Superset מעל Cube

אחרי סיום המעבדה הקודמת, פתחו [10_superset_cube_dashboard_HE.ipynb](10_superset_cube_dashboard_HE.ipynb), בחרו באותו kernel, ובתא הבקרה הגדירו:

```python
RUN_LIVE_SUPERSET = True
START_BASE_STACK_AUTOMATICALLY = True
```

הריצו את התאים לפי הסדר. המחברת מקימה את הבסיס, מפרסמת שתי אצוות ל־Kafka, יוצרת Dataset ודשבורד ב־Superset ובודקת את התרשימים מול Cube, Doris ו־Python. אין צורך במפתח OpenAI או ב־Gradio במסלול הזה.

| פריט | ערך ברירת המחדל במעבדה המקומית |
|---|---|
| כתובת Superset | <http://127.0.0.1:18088> |
| שם משתמש | `admin` |
| סיסמה | `superset-local-demo` |
| Cube REST | <http://127.0.0.1:14001> |
| Cube SQL מהמחשב | `127.0.0.1:15432` |

אלה פרטי הדגמה ציבוריים למעבדה המקומית. תא יצירת הדשבורד מדפיס קישור ישיר לדשבורד של הריצה. אל תפעילו שתי ריצות של מחברת 10 או את בדיקת ה־smoke שלה במקביל על אותם פורטים ושירותי בסיס.

אחרי האצווה הראשונה אמורים להופיע 2 אירועים ו־2 פניות ייחודיות; אחרי השנייה — 5 אירועים ו־4 פניות ייחודיות במצטבר. סטטוס ההצלחה הוא `LIVE_SUPERSET_CUBE_INTEGRATION_VERIFIED`. יש גם לפתוח את הדשבורד ולבדוק את התוויות והתרשימים בדפדפן.

ברירת המחדל של תא הניקוי משאירה את הדשבורד פתוח. בסיום שנו בתא האחרון `CLEANUP_NOW = True` והריצו אותו. הוא עוצר את Superset/Cube ואת משימת Flink של הריצה, ומשאיר את בסיס Polaris ואת ה־volumes. לפני ריצה חדשה מומלץ לבצע Restart Kernel.

למצב לימוד ללא שירותים השאירו `RUN_LIVE_SUPERSET = False`; תאי השירותים יציגו `SKIPPED LIVE`.

## 9. אם מופיעה שגיאה

| הודעה או תופעה | מה לעשות |
|---|---|
| `Missing packages`,‏ `ModuleNotFoundError`, או בקשה להתקין `chat_requirements.txt` | בדקו `sys.executable`, התקינו את קובץ הדרישות לאותו מפרש ובצעו Restart Kernel. |
| `Use JDK 21` אף שמותקנת Java 25 | עדכנו את כל `main`, כולל `ontop_bank_poc/notebook.py`, ובצעו Restart Kernel. |
| `java` ו־`javac` בגרסאות שונות | תקנו את `PATH`, פתחו מחדש את העורך ובדקו שוב מתוך ה־kernel. |
| `Could not inspect ...: error: no such object` | ודאו שגם `ontop_bank_poc/runtime.py` עודכן. אם התחילה הכנה חיה, נקו אותה לפני ריצה חדשה. |
| `Cleanup has started` או `Preparation was already attempted` | סיימו cleanup, בצעו Restart Kernel והתחילו ריצה חדשה מלמעלה. אין לאפס דגלים או לשלוח שוב INSERT שתוצאתו אינה ידועה. |
| `docker info` נכשל או נתקע | הפעילו מחדש Docker Desktop והמתינו ל־Engine תקין לפני ההכנה. |
| פורט Superset/Cube תפוס, או אין Flink slots פנויים | סיימו את המעבדה הקודמת באמצעות תא הניקוי שלה. |
| Gradio ריק בתוך העורך | פתחו את כתובת `localhost` שהודפסה בתא ההפעלה. |
| מפתח OpenAI חסר | עדכנו את `.env`, והריצו את תא טעינת ההגדרות ואת תא הממשק מחדש; אין צורך לפרסם שוב את נתוני הבנק. |

אם שלב חי נכשל, שמרו את ה־traceback המלא ואת הנתיב לתיקיית הראיות לפני הניקוי. במחברת 09 חפשו את `report.json` בתוך `OUTPUT_DIR`; במחברת 10 תא האבחון מופעל באמצעות `SHOW_DIAGNOSTICS=True`.

## 10. היקף הבדיקות והפניות

מחברות 09 ו־10 כוללות בדיקות במאגר. בהרצות שתועדו לפני המיזוג, 09 עברה בדיקות לימוד ו־Gradio ב־Windows וב־Linux, והרצה חיה ב־Docker/Linux עם JDK 21 ו־25. בדיקת Java 25 ב־Windows הייתה **בדיקת רכיבי Java במארח ללא Docker**. בבדיקות הצ׳אט האוטומטיות תשובות OpenAI היו מדומות; הן אינן מאמתות מפתח אישי או קריאה אמיתית למודל. מחברת 10 עברה בדיקת דשבורד חי דרך Superset, Cube ו־Doris ב־Docker/Linux. פלט המחברת במחשב שלכם מאמת את ההרצה המקומית שלכם.

- [הוראות Ontop המלאות](ONTOP_DORIS_QUICKSTART_HE.md).
- [הוראות Superset/Cube המלאות](SUPERSET_CUBE_QUICKSTART_HE.md).
- [דרישות Python של מסלול הבסיס](ontop_bank_poc/requirements.txt).
- [דרישות Python של Gradio](ontop_bank_poc/chat_requirements.txt).
- [הגדרת Superset והפורטים](superset_stack/compose.yaml).
- [uv — התקנה למפרש Python מפורש](https://docs.astral.sh/uv/pip/environments/).
- [בדיקות Ontop על תיקון ההפעלה האחרון](https://github.com/paulavrahami/kafka-python-lesson/actions/runs/50031129213).
- [בדיקת Superset אחרי שינוי המספור](https://github.com/paulavrahami/kafka-python-lesson/actions/runs/50024089022).

קובצי ראיות היסטוריים עשויים עדיין לכלול את מספר המחברת הקודם בשמם. קובצי המחברות להפעלה כיום הם 09 ל־Ontop ו־10 ל־Superset.
