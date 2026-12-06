# מחברת 3 החדשה — הרצה ב־Windows וב־Cursor

פתחו את **[03_confluent_kafka_flink_iceberg_v2_HE.ipynb](03_confluent_kafka_flink_iceberg_v2_HE.ipynb)**. היא מתקנת את בדיקת קיום ה־statement שחסמה יצירה עם הרשאות Flink ברמת compute pool, ומציגה פרטי שגיאת Schema Registry מדויקים יותר. ההוראות כאן משתמשות במשאבים ובקובץ התצורה הקיימים שלכם; הן אינן מעידות שהמסלול החי הושלם בחשבונכם.

## 1. שמרו את הקובץ בתיקייה הקיימת

הורידו את המחברת בשם החדש לתיקיית `iceberg_workshop`, ליד `requirements.txt`, ‏`setup_confluent.py` וקובץ `.env.confluent` הקיים. פתחו אותה ב־Cursor. **השאירו את `.env.confluent` כפי שהוא**; אין צורך להעתיק שוב template או פרופיל, ואין צורך להזין מחדש מפתחות שכבר נשמרו בו.

שם הקובץ החדש מאפשר לשמור את המחברת הישנה עם השינויים המקומיים שלכם. אפשר להשתמש בהורדה בלי `git pull`; אם Git מדווח על שינויים מקומיים, אין צורך לדרוס אותם או לבצע `stash` כדי לפתוח את המחברת החדשה. גם המחברת בשם המקורי בחבילה עודכנה לאותו תוכן.

אם המחברת הישנה כבר הפעילה שאילתת INSERT במצב `RUNNING`, עצרו אותה באמצעות שלב 17 באותה מחברת או לפי שם ה־statement בקונסולה לפני התחלת ריצה נוספת. סגירת מחברת או kernel אינה עוצרת עבודה בענן.

## 2. בחרו את סביבת Python ובדקו אותה

ב־**Select Kernel** בחרו את המפרש הקיים `iceberg_workshop\.venv\Scripts\python.exe`, או kernel רשום שמצביע אליו. שם התצוגה עשוי להיות שונה בין מחשבים; הבדיקה היא המפרש שמריץ בפועל את הקוד.

הריצו בתא זמני במחברת:

```python
import sys
from importlib.metadata import version
import fastavro, pandas, pyarrow, requests
from dotenv import dotenv_values
from confluent_kafka.schema_registry.avro import AvroSerializer
from pyiceberg.catalog.rest import RestCatalog

print("Python:", sys.version.split()[0])
print("Interpreter:", sys.executable)
for package in ("confluent-kafka", "pyiceberg", "pyarrow"):
    print(package, version(package))
```

הסביבה המצורפת מיועדת ל־Python **3.13.12**, עם `confluent-kafka 2.16.2`, ‏`pyiceberg 0.12.0` ו־`pyarrow 26.0.1`. אם import נכשל, התקינו את הדרישות באותה סביבה מתוך PowerShell בתיקיית `iceberg_workshop`, ואז בחרו אותה מחדש:

```powershell
uv pip install --python .\.venv\Scripts\python.exe -r .\requirements.txt
```

אם `.venv` אינה קיימת, עקבו תחילה אחר [התקנת הסביבה](CONFLUENT_SETUP_HE.md). אין צורך ב־`Activate.ps1`.

אפשר לבדוק את שלמות קובץ ההגדרות הקיים:

```powershell
.\.venv\Scripts\python.exe .\setup_confluent.py --check
```

זו בדיקת מבנה מקומית בלבד; היא אינה מאמתת חיבור או הרשאות. מזהי החשבון, ספק הענן, האזור והמפתחות מגיעים מהקובץ הפרטי. ב־GCP האזור לדוגמה הוא `us-east1`; אין לשנותו לדוגמת AWS ‏`us-east-1`.

## 3. הפעילו את הדגלים בתא הבקרה הראשון

בתא הקוד הראשון שמכיל את שלושת הדגלים, החליפו **רק את ערכיהם**:

```python
RUN_LIVE_CLOUD = True
ALLOW_CREATE_DEMO_TABLES = True
ALLOW_STOP_STREAM = False
```

שמרו והריצו את התא. הצבת הדגלים בתא מוקדם אחר אינה מספיקה: תא הבקרה יגדיר אותם מחדש. התחילו לפי הסדר והתקדמו עד שלב 11; עצרו לפני השלב הידני 12. ההרצה החיה יוצרת טופיקים ו־statements ויכולה ליצור חיוב.

## 4. מה צריך לראות לפני שמתקדמים?

| שלב במחברת | התוצאה הנדרשת |
|---|---|
| **3 — תצורה** | הנתיב של קובץ התצורה הקיים ופרטי הריצה. השלימו שדות חסרים לפני פעולות הענן. |
| **8 — יצירה** | שני משפטי `CREATE TABLE`, של raw ושל curated, מגיעים ל־`COMPLETED`. |
| **9 — סכמות** | ארבע סכמות Avro: ‏`raw-key`, ‏`raw-value`, ‏`curated-key`, ‏`curated-value`, עם קידומת ושם הריצה האמיתיים. |
| **10 — זרימה** | ה־INSERT הרציף מגיע ל־`RUNNING`. |
| **11 — מנה ראשונה** | שני אישורי Kafka עבור `e1` ו־`e2`, עם partition ו־offset. |
| **12 — Tableflow ידני** | פתחו את הטופיק ששמו מודפס ב־`CURATED_TOPIC`; בחרו **Enable Tableflow → Apache Iceberg → Use Confluent storage**. |
| **13–14 — קריאה** | חיבור לקטלוג ותצפית Iceberg מאומתת עם שני האירועים; נשמר snapshot ראשון. |
| **15–16 — עדכון ו־time travel** | שליחת `e3`, תצפית של שלוש שורות ב־snapshot חדש, וקריאת ה־snapshot הקודם כל עוד הוא נשמר. |

בשלב 12 השלימו URI ומפתחות Tableflow רק אם הם חסרים. השתמשו באשף המקומי, שבכניסה ריקה שומר credentials קיימים. הריצו `setup_confluent.py --check --require-tableflow`, ואז **רק את תא התצורה בשלב 3** כדי לטעון את העדכון באותו kernel. אם הוחלפו פרטי Tableflow לאחר יצירת catalog, קראו `fresh_tableflow_catalog(force=True)` לאחר הגדרת פונקציות שלב 13. אין צורך ליצור טופיקים או לשלוח את המנה הראשונה שוב.

פרסום Tableflow אסינכרוני. אם זמן התצפית מסתיים, בדקו את הקונסולה וחזרו על **תא התצפית בלבד**. שלחו את `e3` רק אחרי שהמחברת שמרה snapshot מאומת של שני האירועים. [הוראות Tableflow הרשמיות](https://docs.confluent.io/cloud/current/topics/tableflow/get-started/quick-start-managed-storage.html).

## 5. מה תוקן ומה לעשות אם יש שגיאה?

- **יצירת statement:** קודם בוצע GET לשם שעדיין לא נוצר. בקשת הקריאה יכלה להידחות ב־403 לפני שליחת ה־SQL, עם תפקיד המוגבל ל־compute pool. הגרסה החדשה מתחילה בבקשת POST ל־pool המוגדר. היא אינה מתעלמת מכל 403 ואינה משנה הרשאות. `FlinkDeveloper` ברמת ה־pool מתיר יצירת statements בו; אם **ה־POST עצמו** מחזיר 403, יש לבדוק את מפתח Flink, ה־scope וההרשאות. [הגדרת התפקיד](https://docs.confluent.io/cloud/current/security/access-control/rbac/predefined-rbac-roles.html#flinkdeveloper), [הבדלי נראות ברמת pool](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/flink-rbac.html#access-to-flink-resources).
- **תוצאת POST לא ודאית:** המחברת שומרת את הניסיון בתוך ה־kernel ומונעת POST נוסף לפני בירור. בדקו את שם ה־statement בקונסולה. אל תאפסו את ה־kernel ואל תחליפו מזהה ריצה כדי לעקוף את המצב.
- **Schema Registry:** השגיאה מציינת את ה־subject המדויק, HTTP status ו־Schema Registry error code כשזמינים. אם הסכמה חסרה, בדקו תחילה ששני משפטי שלב 8 של אותה ריצה הושלמו ושכתובת ה־Registry שייכת לסביבה הנכונה. אין צורך לשלוח הודעה ראשונה כדי ליצור את הסכמות: `CREATE TABLE` יוצר אותן. [התנהגות CREATE TABLE](https://docs.confluent.io/cloud/current/flink/reference/statements/create-table.html).

## 6. סיום הריצה

השאירו את ה־kernel פתוח. בתא נפרד הגדירו `ALLOW_STOP_STREAM = True`, ואז הריצו **רק את תא שלב 17**, כש־`RUN_LIVE_CLOUD` עדיין `True`. המתינו ל־`STOPPED`. אל תריצו מחדש את תא הבקרה הראשון לצורך העצירה, משום שהוא מחזיר את דגל העצירה ל־`False`.

עצירת Flink אינה משביתה Tableflow או Kafka. פעלו לפי הוראות הניקוי בשלב 17 רק עבור משאבי המעבדה שאינכם צריכים; אין למחוק pool או אשכול משותפים. אובדן ה־kernel מאבד את מעקב הבקשות ואישורי המשלוח המקומיים, אך לא עוצר את השירותים בענן.
