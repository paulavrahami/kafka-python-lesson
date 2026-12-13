# מחברת 5 — Polaris, Flink ו־Doris

> **להתחלה מחדש אחרי `port is already allocated`:** פתחו את [מחברת 5ב החדשה](05b_polaris_doris_fresh_start_HE.ipynb) ופעלו לפי [מדריך ההרצה מחדש](POLARIS_RESTART_QUICKSTART_HE.md). היא בוחרת פורטים פנויים ומכינה מחדש את סביבת Polaris תוך שמירת ה־volumes.

מחברת ההמשך: [05_polaris_multi_engine_HE.ipynb](05_polaris_multi_engine_HE.ipynb).

נריץ סביבה מקומית ב־Docker שבה Kafka מזרים אירועים ל־Flink, ו־Flink כותב לטבלת Iceberg. **גם Flink במצב batch וגם Doris יקראו את אותה טבלה דרך Polaris.** נבדוק שתי אצוות, snapshots והרשאת קריאה בלבד.

הסביבה חדשה ומבודדת ממחברת 2: פרויקט Compose בשם `ai-polaris-lab`, רשת, volumes ופורטים נפרדים. אין העברה אוטומטית של טבלאות מהקטלוג הישן ואין צורך בחשבון Confluent או במפתחות ענן.

### איך Doris קורא את הטבלה?

Doris כולל Frontend ‏(FE) לתכנון השאילתה ולגישה לקטלוג, ו־Backend ‏(BE) לסריקת הנתונים ולביצוע החישוב. במעבדה שני הרכיבים רצים בשירות Docker אחד בשם `doris`.

1. **דרך Polaris:** מחבר Iceberg של Doris פונה לקטלוג עם זהות השירות. פעולת `LoadTable` בודקת הרשאות קטלוג ומחזירה את מטא־דאטה הטבלה ואת מיקומו. כך המנוע יודע איזה מצב טבלה הוא עומד לקרוא.
2. **ישירות מ־MinIO:** לפי המטא־דאטה, Doris קורא את רשימות ה־manifests, קובצי ה־manifest וקובצי הנתונים הנדרשים. במעבדה הוא משתמש במפתחות MinIO קבועים שמוגדרים אצלו. קובצי הנתונים אינם מועברים דרך Polaris.

**שני החיבורים נדרשים למסלול השאילתה המוגדר כאן:** Polaris מספק פתרון טבלה והרשאות קטלוג; MinIO מספק גישה לקבצים והרשאות אחסון. המחברת מציגה גם תרשים ארכיטקטורה מלא וגם תרשים בקשה/תשובה ממוקד לקריאת Doris. המספור מתאר תלות לוגית; מטמון מטא־דאטה יכול לחסוך פניות חוזרות לקטלוג.

## 1. פותחים את קובצי המעבדה

### חבילת ZIP של השיעור

חלצו את **כל** החבילה, פתחו ב־Cursor את התיקייה שחולצה, ופתחו טרמינל בתיקיית `iceberg_workshop` שבתוכה. המשיכו לשלב 2; אין צורך ב־Git כדי להשתמש בחבילה.

החבילה צריכה לכלול את המחברת, את כל `polaris_stack`, ואת `local_stack/Minio.Dockerfile`. הקובץ האחרון משמש לבניית MinIO דרך Compose, אף שמחברת 2 אינה דרושה. שמרו על מבנה התיקיות המקורי.

### מאגר Git קיים

ב־PowerShell, מתוך תיקיית המאגר הקיימת:

```powershell
cd C:\Users\paula\projects\kafka-python-lesson
git status
git pull --ff-only
cd iceberg_workshop
```

אם Git מדווח על שינויים מקומיים שמונעים את העדכון, שמרו אותם לפני שממשיכים. אין צורך ב־`reset --hard` כדי לקבל את המחברת החדשה.

למחשב חדש:

```powershell
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson\iceberg_workshop
```

שמרו יחד את המחברת, את כל תיקיית `polaris_stack` ואת `local_stack/Minio.Dockerfile`. הורדת קובץ ה־Notebook בלבד אינה מספיקה להרצת Docker.

אם כבר הרצתם גרסה קודמת של מעבדה 5, הפעילו תחילה את תא הניקוי שלה לפני אתחול ה־kernel.
ההפעלה האוטומטית מסירה קונטיינרים שנותרו מהתצורה הקודמת באמצעות `--remove-orphans`,
כדי לפנות גם את פורט `18080` ל־Doris. ה־volumes ונתוני המעבדה נשמרים.
לאחר `git pull` הפעילו **Restart Kernel** והריצו את המחברת מההתחלה.

לסביבה קודמת שעדיין רצה, ובפרט אם ה־kernel הקודם נסגר לפני ניקוי, בצעו עצירה חד־פעמית מתוך `iceberg_workshop` לפני ההרצה החדשה:

```powershell
docker compose -f polaris_stack/compose.yaml down --remove-orphans
```

כך נעצרת גם עבודת ה־Flink הישנה ומתפנים משאבי ההרצה. הפקודה שומרת את ה־volumes; אל תוסיפו `-v`.

## 2. מכינים kernel למחברת

אפשר להשתמש בסביבת Python 3.12 ומעלה שכבר כוללת IPython ו־Jupyter. **אין דרישה לגרסת patch מסוימת או לשם kernel מסוים.** מנועי Java רצים ב־Docker; אין התקנת PyFlink או לקוח Kafka בינארי ב־Python.

לסביבה נפרדת, מתוך `iceberg_workshop`:

```powershell
uv python install 3.12
uv venv --python 3.12 .venv-polaris
uv pip install --python .venv-polaris\Scripts\python.exe -r polaris_stack\requirements.txt
.\.venv-polaris\Scripts\python.exe -m ipykernel install --user --name polaris-lab --display-name "Python - Polaris Lab"
```

אין צורך להריץ `Activate.ps1` או לשנות את מדיניות PowerShell. אל תיצרו את הסביבה מחדש אם היא כבר קיימת ומשמשת אתכם; אפשר לבחור את ה־interpreter הקיים.

ב־Cursor:

1. פתחו את תיקיית המאגר או את התיקייה המלאה שחולצה מחבילת השיעור.
2. פתחו את המחברת `iceberg_workshop/05_polaris_multi_engine_HE.ipynb`.
3. בחרו **Select Kernel → Python Environments → `.venv-polaris`**, או `Python - Polaris Lab`.
4. אם השם אינו מופיע, בחרו ישירות את `iceberg_workshop\.venv-polaris\Scripts\python.exe`.
5. ודאו שבתא הראשון `Kernel executable` מציג את הסביבה שבחרתם.

אפשר גם לפתוח JupyterLab:

```powershell
.\.venv-polaris\Scripts\python.exe -m jupyterlab
```

ב־Linux/macOS הפקודות מקבילות, עם `.venv-polaris/bin/python`:

```bash
uv python install 3.12
uv venv --python 3.12 .venv-polaris
uv pip install --python .venv-polaris/bin/python -r polaris_stack/requirements.txt
.venv-polaris/bin/python -m ipykernel install --user --name polaris-lab --display-name "Python - Polaris Lab"
.venv-polaris/bin/python -m jupyterlab
```

## 3. מריצים תחילה ללא שירותים

השאירו את דגל הבקרה כך:

```python
RUN_LIVE_POLARIS = False
```

ברירת המחדל בקוד קוראת משתנה סביבה ומתקבלת כ־`False` כאשר הוא אינו מוגדר. אפשר להחליף את השורה במפורש בערך לעיל.

הפעילו **Restart Kernel and Run All**. במחברת יוצגו התכנון, הנתונים הצפויים וה־SQL. שלבי השירותים ידווחו `SKIPPED LIVE`. לא מתבצעת הפעלת Docker, שליחת הודעות או בדיקת הרשאות.

**הצלחה במסלול הזה בודקת את הכנת המחברת בלבד; היא אינה הצלחת אינטגרציה.**

## 4. מכינים Docker

פתחו Docker Desktop והמתינו שהמנוע יפעל. השתמשו ב־Linux containers וב־Compose v2. הסביבה כוללת Flink, Kafka, Polaris, MinIO, PostgreSQL ו־Doris עם FE ו־BE; מומלץ להתחיל עם כ־12–16 GB זמינים ל־Docker, בהתאם למחשב ולשירותים אחרים שפועלים עליו. זו הערכת תכנון למעבדה, ולא סף שנמדד בכל מחשב.

בטרמינל:

```powershell
docker version
docker compose version
```

בדקו שהפורטים הבאים פנויים:

| שירות | מהמחשב המארח | כתובת בתוך Docker | תפקיד |
|---|---|---|---|
| Polaris | `http://127.0.0.1:18181` | `http://polaris:8181` | API של קטלוג וניהול |
| Polaris health | `http://127.0.0.1:18182` | שירות הניהול של Polaris | בדיקות זמינות |
| Flink Web UI | `http://127.0.0.1:18081` | `http://jobmanager:8081` | משימות ו־checkpoints |
| Flink SQL Gateway | `http://127.0.0.1:18083` | `http://sqlgateway:8083` | הגשת SQL |
| Doris FE HTTP | `http://127.0.0.1:18080` | `http://doris:8030` | ממשק HTTP להגשת SQL ולתצפית |
| Doris MySQL | `127.0.0.1:19030` | `doris:9030` | חיבור לקוח SQL בפרוטוקול MySQL |
| MinIO API | `http://127.0.0.1:19020` | `http://minio:9000` | קבצי הנתונים והמטא־דאטה |
| MinIO Console | `http://127.0.0.1:19021` | `http://minio:9001` | עיון באחסון |
| Kafka | `127.0.0.1:39092` | `kafka:9092` | אירועים |
| PostgreSQL | אינו דורש פורט מארח | שירות `postgres` | אחסון עמיד לנתוני הקטלוג |

הכתובות הפנימיות אינן מיועדות לדפדפן במחשב. `localhost` בתוך קונטיינר מציין את הקונטיינר עצמו.

פרטי הגישה שמופיעים בקובצי המעבדה מיועדים ל־Docker המקומי בלבד. הפורטים הנחשפים קשורים ל־`127.0.0.1`. אין להשתמש בתצורה כפי שהיא כשירות ציבורי.

## 5. מריצים את המעבדה החיה

בתא הבקרה:

```python
RUN_LIVE_POLARIS = True
START_STACK_AUTOMATICALLY = True
STOP_STACK_AT_END = False
```

אם אין ריצה חיה קודמת, הפעילו **Restart Kernel and Run All**, או התקדמו תא אחר תא לצורך השיעור. אם ריצה חיה כבר התחילה, הפעילו תחילה את תא הניקוי בסופה לפני אתחול ה־kernel.

התהליך:

1. הכנת תכנון ונתונים צפויים.
2. הפעלת Docker ובדיקת מוכנות השירותים.
3. הכנת קטלוג `workshop`, זהויות והרשאות ב־Polaris.
4. יצירת topic ו־namespace חדשים לריצה, וטבלת `ticket_events`.
5. הגשת משימת Flink רציפה מ־Kafka אל Iceberg.
6. פרסום אצווה ראשונה והמתנה ל־checkpoint ול־commit.
7. רענון מטא־דאטה ב־Doris, קריאה סופית ב־Flink batch וקריאה ב־Doris, והשוואת כל הרשומות.
8. פרסום אצווה נוספת, בדיקת snapshot חדש והשוואה נוספת.
9. קריאה היסטורית ובדיקת הרשאת קריאה בלבד.
10. הצגת דוח תוצאות וביטול משימת ההזרמה.

הקטלוג המקומי נקרא `lake` בתוך המנועים; הוא מצביע לקטלוג Polaris בשם `workshop`. מרחב השמות הייחודי לריצה מונע ערבוב נתונים עם ריצות אחרות.

הנתונים הם יומן אירועים בהוספה. במעבדה המקורית האצווה הראשונה כוללת חמש הודעות ומניבה שני אירועים תקינים (`e1`, `e2`); האצווה השנייה כוללת ארבע הודעות ומוסיפה שלושה אירועים (`e3`, `e4`, `e5`). התוצאה הסופית היא חמישה אירועים, שמייצגים ארבעה מזהי פנייה שונים: `101`, `102`, `105`, `106`. לפנייה `101` נשמרים שני אירועים; אירוע חדש אינו מחליף רשומה קודמת. `COUNT(*)` כאן הוא מספר אירועים. מכיוון שאירועי `closed` מסוננים החוצה, גם מספר מזהי הפנייה השונים אינו מעיד על מספר הפניות הפתוחות כעת. הטבלה שומרת את היסטוריית האירועים שהתקבלו, ולא את המצב העדכני של כל פנייה. בדיקת ההצלחה משווה גם את הערכים, ולא רק את המספרים.

### אפשרות: הפעלת השירותים מראש

מתוך `iceberg_workshop`:

```powershell
docker compose -f polaris_stack/compose.yaml up -d --build --remove-orphans postgres polaris-bootstrap minio polaris kafka jobmanager taskmanager sqlgateway
docker compose -f polaris_stack/compose.yaml ps
```

הפקודה מפעילה את שירותי הבסיס. המחברת מפעילה את שירות `doris` אחרי הכנת Polaris, בודקת SQL זמין ו־Backend פעיל, ואז מכינה בו את הקטלוג החיצוני. בתמונת `apache/doris:all-in-one-4.1.5` יש FE ו־BE יחד. לאחר מכן הגדירו במחברת `START_STACK_AUTOMATICALLY=False`. המחברת עדיין תמתין למוכנות השירותים ותכין את רכיבי הריצה. ההורדה והבנייה הראשונות עשויות להימשך מספר דקות ודורשות אינטרנט; בניית Flink כוללת הורדת מחברים.

### אפשרות לאוטומציה

לפני פתיחת Jupyter באותו טרמינל PowerShell:

```powershell
$env:POLARIS_LAB_LIVE = "1"
.\.venv-polaris\Scripts\python.exe -m jupyterlab
```

את מצב ההרצה בפועל בודקים בפלט התא הראשון. כדי לחזור לברירת מחדל ללא שירותים, הסירו את המשתנה או קבעו אותו ל־`"0"` לפני הפעלת kernel חדש.

## 6. מה נחשב הצלחה?

במסלול חי, כל אלה צריכים להיבדק:

- משימת Flink התחילה והשלימה checkpoint.
- הטבלה קיבלה snapshot שניתן לקריאה.
- Flink ו־Doris מחזירים רשומות זהות לתוצאה הצפויה אחרי כל אצווה.
- לאחר האצווה השנייה נשמר snapshot שונה.
- הקריאה ההיסטורית מחזירה את רשומות האצווה הראשונה.
- בדיקת הקריאה מצליחה בזהות המוגבלת, ופעולת הכתיבה שנבדקת נדחית בשל הרשאה.

שגיאת הרשאה צפויה נבדקת לפי תגובת השירות. Timeout או חיבור שנכשל אינם הוכחה לאכיפת הרשאות.

### גבול בדיקת ההרשאות

המעבדה בודקת **הרשאות קטלוג**. מנועי הבסיס משתמשים בזהות המנהל המקומית כדי לפשט את ההקמה; בדיקת ההרשאות יוצרת זהות נפרדת לקריאה בלבד. בסביבה ארגונית יש להגדיר לכל מנוע זהות והרשאות משלו. מפתחות האחסון המקומיים מאפשרים ללקוחות גישה ל־MinIO, ולכן בדיקת RBAC זו אינה מוכיחה חסימה של גישה ישירה לקבצים. בסביבה ארגונית צריך לתכנן גם הרשאות אחסון, ובתצורות נתמכות אפשר להשתמש ב־Credential Vending. בדיקת ההרשאות פונה ישירות ל־Polaris עם זהות קריאה נפרדת; היא אינה משנה את משתמש ה־SQL של Doris. Iceberg snapshots ותמיכה ב־time travel הם יכולות של פורמט הטבלה ושל המנוע; אין לייחס אותן ל־Polaris בלבד.

## 7. אבחון ללא שליחה חוזרת

```powershell
docker compose -f polaris_stack/compose.yaml ps
docker compose -f polaris_stack/compose.yaml logs --tail 100 polaris
docker compose -f polaris_stack/compose.yaml logs --tail 100 jobmanager taskmanager
docker compose -f polaris_stack/compose.yaml logs --tail 100 doris
docker compose -f polaris_stack/compose.yaml logs --tail 100 kafka
```

אפשר גם לשנות `SHOW_DIAGNOSTICS=True` בתא האבחון ולהריץ רק אותו. מיקום תיקיית התוצאות מודפס בתחילת המחברת.

| תקלה | פעולה מועילה |
|---|---|
| `ModuleNotFoundError: polaris_stack` | פתחו את תיקיית המאגר המלאה; ודאו ש־`polaris_stack/lab.py` נמצא ליד המחברת |
| kernel אינו מופיע | בחרו את הנתיב `.venv-polaris\Scripts\python.exe`, או רשמו שוב את ה־kernel לפי שלב 2 |
| Docker לא זמין | הפעילו Docker Desktop ובדקו `docker version` באותו מחשב שבו ה־kernel פועל |
| פורט תפוס | בדקו את הפורט המדויק שבשגיאה; הפורטים של מעבדה זו שונים ממחברת 2 |
| Polaris מחזיר 401 | בדקו אימות וזהות; אין להחליף token מקומי במפתח Confluent |
| Polaris מחזיר 403 בשלב שאמור להצליח | בדקו תפקידים והרשאות לקטלוג ול־namespace הנוכחיים |
| אין שורות אחרי שליחה | בדקו Flink job, checkpoints, לוגי sink וגישה לאחסון לפני ששולחים שוב |
| Doris רואה טבלה אך לא קורא קבצים | בדקו Backend פעיל, כתובת MinIO מתוך Docker והרשאות אחסון |
| Doris מציג את מצב הטבלה הקודם | העזר מבצע `REFRESH TABLE` לפני הבדיקה; ודאו שהקריאה משתמשת בשם הטבלה והריצה הנכונים |
| תוצאות שונות בין המנועים | בדקו שההרצה קוראת את אותו namespace ושפרסום ה־snapshot הושלם |
| מספר שורות גדול מהצפוי | בדקו האם אצווה פורסמה שוב; התחילו ריצה חדשה אחרי ניקוי |

אם שליחת אצווה נכשלה, ייתכן שחלק מההודעות כבר הגיעו. **אל תאפסו את מעקב האצוות ואל תשלחו אוטומטית פעם נוספת.** שמרו לוגים, הפעילו ניקוי והתחילו ריצה חדשה. תא קריאה או תצפית אפשר להריץ שוב לאחר טיפול בתקלה; הוא אינו מפרסם אירועים.

## 8. מסיימים ושומרים את הנתונים

הריצו את תא הניקוי במחברת. ברירת המחדל מבטלת את משימת הריצה אך משאירה את השירותים לעיון.

בסיום השיעור:

```powershell
docker compose -f polaris_stack/compose.yaml down
```

הפקודה עוצרת את שירותי המעבדה ושומרת את ה־volumes. PostgreSQL שומר את נתוני הקטלוג, MinIO שומר את הקבצים ו־Kafka שומר את הודעותיו בהתאם לתצורה. **אין להוסיף `-v`** אלא אם החלטתם למחוק במכוון את כל נתוני המעבדה הזאת.

אם ה־kernel אבד באמצע ריצה, הפעילו `down` לפני התחלת ריצה חדשה כדי לסגור את משימת ההזרמה הישנה. מזהה הריצה הבא ייצור שמות חדשים; נתונים מהריצה הקודמת אינם נמחקים אוטומטית.

## מקורות

- [סרטון ההיכרות שנבחר לשיעור](https://www.youtube.com/watch?v=hImJk7DCbSE)
- [Apache Polaris](https://polaris.apache.org/)
- [Polaris עם Flink](https://polaris.apache.org/guides/flink/)
- [Polaris עם Doris](https://doris.apache.org/docs/4.x/lakehouse/metastores/iceberg-rest/#example-configurations)
- [Iceberg specification](https://iceberg.apache.org/spec/)
- [Flink SQL Gateway](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql-gateway/overview/)
- [Doris Iceberg connector](https://doris.apache.org/docs/4.x/lakehouse/catalogs/iceberg-catalog/)
- [Polaris Credential Vending](https://polaris.apache.org/releases/1.9.1/vended-credentials/)
- [UV עם Jupyter](https://docs.astral.sh/uv/guides/integration/jupyter/)

הסרטון משמש מקור היכרות והשראה. ההפעלה המצורפת היא מעבדת המשך מקורית; היא אינה תמלול הסרטון. בדיקת ההתקנה והאינטגרציה החיה זמינה ב־[GitHub Actions](https://github.com/paulavrahami/kafka-python-lesson/actions/workflows/polaris-lab.yml): היא בונה Docker, מריצה את שתי האצוות ומשווה את שני המנועים, היסטוריית הטבלה והרשאות הקטלוג. הצגת תכנון מקומי בלבד אינה שקולה להרצת Docker מקצה לקצה.
