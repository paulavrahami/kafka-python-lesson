# מחברת 5ב — Doris ו־Polaris: התחלה מחדש

המחברת: [05b_polaris_doris_fresh_start_HE.ipynb](05b_polaris_doris_fresh_start_HE.ipynb).

הגרסה הזו מיועדת להרצה מלאה מחדש לאחר תקלה כמו `Bind for 127.0.0.1:18081 failed: port is already allocated`.
היא כוללת את התרגיל המלא של מחברת 5: שתי אצוות Kafka, כתיבה ב־Flink לטבלת Iceberg, קריאה ב־Flink וב־Doris דרך Polaris, שני snapshots, קריאה היסטורית ובדיקת הרשאת קטלוג לקריאה בלבד.

## מה לעשות עם השירותים שכבר רצים ב־Docker?

אפשר להשאיר אותם כפי שהם. בשלב 2 המחברת עוצרת ומסירה את הקונטיינרים של **`ai-polaris-lab` בלבד**, ובהמשך יוצרת אותם מחדש. היא שומרת את ה־volumes שבהם נמצאים נתוני PostgreSQL, MinIO, Kafka, Flink ו־Doris. פרויקטים אחרים ממשיכים לפעול.

אין צורך למחוק ידנית קונטיינרים, תמונות או volumes. ההתחלה מחדש מפסיקה גם עבודות Flink ישנות של מעבדה זו. בזמן ההרצה השתמשו במחברת 5ב בלבד עבור סביבת Polaris.

## 1. הורדת הגרסה החדשה

אם מאגר הקוד הקיים ללא שינויים מקומיים מתנגשים, הריצו ב־PowerShell:

```powershell
cd "$HOME\projects\kafka-python-lesson"
git pull --ff-only origin main
```

אם Git מסרב לעדכן בגלל שינויים מקומיים או היסטוריה שהתפצלה, צרו עותק חדש לצד הקיים. כך נשמרים הקבצים שערכתם:

```powershell
cd "$HOME\projects"
git clone https://github.com/paulavrahami/kafka-python-lesson.git kafka-python-lesson-polaris-restart
cd kafka-python-lesson-polaris-restart
```

פתחו ב־Cursor את תיקיית המאגר המעודכנת, ואז את:

```text
iceberg_workshop/05b_polaris_doris_fresh_start_HE.ipynb
```

שמרו את כל תיקיית המאגר: המחברת נעזרת ב־`polaris_stack` וב־`local_stack/Minio.Dockerfile`. הורדת קובץ המחברת לבדו אינה מספיקה להרצה.

## 2. בחירת Python והפעלת Docker

פתחו Docker Desktop במצב Linux containers והמתינו עד שהוא מוכן.
בחרו במחברת את ה־kernel שבו השתמשתם למעבדת Polaris; Python 3.12 ומעלה מתאים, כולל Python 3.13.

אם אין סביבת מחברת מותקנת, מתוך `iceberg_workshop`:

```powershell
uv python install 3.12
uv venv --python 3.12 .venv-polaris
uv pip install --python .venv-polaris\Scripts\python.exe -r polaris_stack\requirements.txt
.\.venv-polaris\Scripts\python.exe -m ipykernel install --user --name polaris-lab --display-name "Python - Polaris Lab"
```

אין צורך לבצע התקנה מחדש אם ה־kernel הקיים כבר פועל.

## 3. הרצה מתחילת המחברת

1. עצרו הרצת תאים במחברת הקודמת וסגרו אותה.
2. פתחו את מחברת 5ב ובחרו **Restart Kernel**.
3. בדקו שבתא ההגדרות מודפס `Live mode: True`. ברירת המחדל במחברת החדשה היא הרצה חיה. אם הוגדר אצלכם `POLARIS_LAB_LIVE=0`, שנו את `RUN_LIVE_POLARIS` ל־`True` בתא ההגדרות.
4. הריצו לפי הסדר, או בחרו **Run All**. ההרצה נעצרת אם אחת הבדיקות נכשלת.

שלב 2 מכין את סביבת המעבדה מחדש, בודק את כל תשעת הפורטים וקובע את משתני הסביבה **לפני** יצירת `PolarisLab`.
הפורט המועדף ל־Flink הוא `28081`; העדפה ידנית או משתנה סביבה קיים גוברים על ברירת המחדל. אם פורט תפוס, נבחר פורט זמין אחר.

מפת הכתובות שתודפס היא המקור לפתיחת הממשקים: Flink UI, Doris UI, MinIO Console, Polaris ו־SQL Gateway. אין להסתמך על `18081` מההרצה הקודמת. ממשק Doris זמין לאחר שלב 6.

התקשורת הפנימית בין הקונטיינרים ממשיכה להשתמש בשמות שירות, למשל `jobmanager:8081` ו־`kafka:9092`. בחירת הפורטים משנה את הגישה מהמחשב המארח.

## מה אמור להופיע בהרצה מוצלחת?

| שלב | מה בודקים |
|---|---|
| הכנה | `READY_TO_START`, תשעה פורטים שנבדקו וכתובות השירותים |
| הפעלת הסביבה | `LIVE: service readiness checks completed.` |
| אצווה ראשונה | שתי רשומות זהות ב־Flink וב־Doris ו־snapshot ראשון |
| אצווה שנייה | חמש רשומות זהות ו־snapshot חדש |
| קריאה היסטורית | שתי הרשומות של ה־snapshot הראשון |
| הרשאות | קריאה דרך הקטלוג מותרת ועדכון בזהות לקריאה בלבד נדחה |
| דוח סופי | `LIVE_NOTEBOOK_CHECKS_PASSED` |

אלה התוצאות הצפויות של נתוני ההדגמה. רק פלט מהרצה חיה מוכיח שהבדיקות עברו במחשב שלכם.

## אם יש תקלה

- **Docker לא מגיב:** ודאו ש־Docker Desktop במצב Linux containers ושפקודת `docker version` פועלת ב־Terminal של Cursor.
- **התנגשות פורט נוספת:** בדיקת פורט אינה שומרת אותו עד הפעלת Docker. שירות אחר עשוי לתפוס אותו בינתיים. אם טרם נוצר pipeline, הריצו מחדש את שלבים 2–5; אם נוצרה משימה, הריצו קודם את תא הניקוי בסוף המחברת.
- **כשל אחרי שליחת אצווה:** השתמשו בתא האבחון ובתא הניקוי. מחברת 5ב יוצרת topic ו־namespace חדשים בכל ריצה, כדי לשמור הפרדה בין נתוני הריצות.
- **`OFFLINE_ONLY`:** זו הרצה מקומית בלבד. היא אינה מפעילה Docker ואינה בודקת פורטים, שאילתות או הרשאות חיות.

לוג ההכנה נשמר ב־`outputs/polaris_restart/startup.log`, ומפת הפורטים ב־`startup.json`. שאר הלוגים נשמרים בתיקיית הריצה המודפסת במחברת.

## סיום

תא הניקוי מסיים את עבודת Flink וסוגר את ה־sessions של הריצה. ברירת המחדל `STOP_STACK_AT_END=False` משאירה את השירותים פתוחים לעיון. להגדרה `True` יש השפעה בעת הרצת תא הניקוי: הקונטיינרים של המעבדה נעצרים וה־volumes נשמרים.

להסבר הארכיטקטורה, ההרשאות והתפקיד של כל שירות ראו את [מדריך Polaris המלא](POLARIS_QUICKSTART_HE.md).
