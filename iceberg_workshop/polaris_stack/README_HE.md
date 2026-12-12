<div dir="rtl">

# סביבת Polaris המקומית — מחברת 05

המשך לסדנת Kafka, Flink ו־Iceberg: אירועים נכנסים ל־Kafka, Flink מסנן ומנרמל אותם וכותב לטבלת Iceberg. Flink SQL במצב Batch ו־Trino SQL קוראים מאותה טבלה דרך אותו קטלוג Polaris. הקבצים נשמרים ב־MinIO, ומצב הקטלוג נשמר ב־PostgreSQL.

המחברת הראשית: [05_polaris_multi_engine_HE.ipynb](../05_polaris_multi_engine_HE.ipynb).
התחלה לסטודנטים: [POLARIS_QUICKSTART_HE.md](../POLARIS_QUICKSTART_HE.md).

## מה נבדק בתרגיל

1. אצווה ראשונה: חמש הודעות Kafka; שתי רשומות תקינות מתקבלות בטבלה.
2. שאילתת SQL זהה בשני מנועים: Flink ו־Trino; השוואת כל השדות, לא רק COUNT.
3. אצווה שנייה: ארבע הודעות נוספות; שלוש תקינות מתקבלות, ובסך הכול חמש רשומות.
4. נצפה Snapshot חדש ונבדק שה־checkpoint של Flink הושלם.
5. Trino קורא את ה־Snapshot הראשון באמצעות Time Travel ומחזיר שוב שתי רשומות.
6. זהות קריאה ייעודית מקבלת HTTP 200 לטעינת הטבלה דרך Polaris, אך HTTP 403 לניסיון עדכון שלה. שגיאת אימות 401, שגיאת שם 404 או שגיאת שרת 500 אינן נחשבות להצלחת הבדיקה.

## הרכיבים

| רכיב | גרסה | תפקיד |
|---|---|---|
| Apache Polaris | 1.9.1 | Iceberg REST Catalog והרשאות |
| Polaris admin tool | 1.9.1 | אתחול ה־realm במסד הקטלוג |
| PostgreSQL | 17.7 | שמירה עמידה של מצב הקטלוג |
| Apache Kafka | 3.9.1 | מקור האירועים |
| Apache Flink | 1.20.3 | עיבוד רציף ושאילתות Batch |
| Iceberg Flink runtime | 1.9.2 | מחבר Iceberg עם format-version=2 |
| Kafka SQL connector | 3.4.0-1.20 | מחבר Kafka של Flink |
| Trino | 484 | מנוע SQL נוסף |
| MinIO | RELEASE.2025-10-15T17-29-55Z | אחסון אובייקטים תואם S3; נבנה ממקור מוצמד |

תמונות Polaris, כלי הניהול, PostgreSQL, Kafka ו־Trino מוצמדות גם ל־digest. תמונת Flink נבנית מ־`Flink.Dockerfile` המקומי, עם אותן גרסאות ותמונת בסיס של מחברת 02 ועם ניסיונות חוזרים מוגבלים לשגיאות הורדה זמניות מ־Maven. תמונת MinIO נבנית מה־Dockerfile המוצמד של מחברת 02. אין שימוש בתג `latest`.

## כתובות מקומיות

| שירות | כתובת ברירת מחדל | משתנה סביבה לשינוי הפורט |
|---|---|---|
| Polaris API | http://127.0.0.1:18181 | POLARIS_API_PORT |
| Polaris health | http://127.0.0.1:18182/q/health | POLARIS_HEALTH_PORT |
| Flink UI | http://127.0.0.1:18081 | POLARIS_FLINK_PORT |
| Flink SQL Gateway | http://127.0.0.1:18083 | POLARIS_GATEWAY_PORT |
| Trino | http://127.0.0.1:18080 | POLARIS_TRINO_PORT |
| MinIO API | http://127.0.0.1:19020 | POLARIS_MINIO_PORT |
| MinIO console | http://127.0.0.1:19021 | POLARIS_MINIO_CONSOLE_PORT |
| Kafka host listener | 127.0.0.1:39092 | POLARIS_KAFKA_PORT |

יש להגדיר משתנים אלה לפני יצירת `PolarisLab` ולפני הפעלת Compose. בתוך Docker משתמשים בשמות השירותים, לדוגמה `polaris:8181`, `minio:9000` ו־`kafka:9092`. הקטלוג הוא `workshop`; לכל הרצה מרחב שמות `lab_<run_id>` ו־topic נפרד. הטבלה נקראת `ticket_events`.

## הפעלה אוטומטית למרצה ול־CI

מתיקיית השורש של המאגר:

</div>

```powershell
# ברירת המחדל: תכנון בלבד, ללא Docker וללא רשת
python iceberg_workshop/polaris_stack/smoke_test.py

# הרצה חיה מלאה; --live הוא הסכמה מפורשת להפעלת Docker
python iceberg_workshop/polaris_stack/smoke_test.py --live

# בסיום גם עוצרים את שירותי המעבדה, ושומרים את ה-volumes
python iceberg_workshop/polaris_stack/smoke_test.py --live --stop
```

<div dir="rtl">

הפונקציה `start()` מפעילה תחילה את התשתית ללא Trino. הפונקציה `bootstrap()` יוצרת את ה־bucket והקטלוג, מעניקה הרשאת תוכן לתפקיד המעבדה ואז מפעילה את Trino. כך המחבר של Trino אינו מנסה להתחבר לקטלוג שטרם נוצר.

הסקריפט מדפיס הצלחה חיה רק אם כל בדיקות שני המנועים, שתי האצוות, ה־Snapshot ההיסטורי וההרשאות הצליחו. קובצי תוצאות ולוגים נמצאים ב־`iceberg_workshop/outputs/notebook05_<run_id>/` ואינם מיועדים ל־Git. בתיקייה זו `run_report.json` הוא דוח התוצאה.

## התמדה, עצירה וניקוי

`cleanup()` מבטל רק את עבודת Flink שנוצרה בהרצה הנוכחית וסוגר את שני מפגשי SQL Gateway. `cleanup(stop_stack=True)` גם עוצר את פרויקט Docker של המעבדה. אין מחיקה אוטומטית של טבלאות, topics או volumes.

PostgreSQL שומר את הקטלוג; MinIO שומר בנפרד את קובצי הטבלאות. כל הרצה מקבלת namespace חדש, ולכן אין צורך למחוק את נתוני התרגיל הקודם כדי לחזור על התרגיל. מחיקת ה־volume של PostgreSQL בלי טיפול ב־MinIO עלולה להשאיר קבצים שאינם רשומים בקטלוג; מחיקת MinIO בלי מסד הקטלוג עלולה להשאיר הפניות לקבצים חסרים. פעולות איפוס כאלה נעשות ידנית בלבד.

## גבולות ההדגמה

זו סביבת לימוד מקומית: השירותים נחשפים רק ב־127.0.0.1, עם סיסמאות הדגמה פומביות וקבועות. Trino ו־Flink משתמשים בזהות הניהול המקומית כדי לפשט את התרגיל. בדיקת ההרשאות יוצרת זהות קריאה נפרדת דרך Management API.

**Credential Vending אינו מופעל במעבדה.** הקטלוג מוגדר עם `stsUnavailable=true` והמנועים משתמשים במפתחות MinIO המקומיים. לכן בדיקת RBAC מוכיחה אכיפה של Polaris דרך ממשק הקטלוג בלבד; היא אינה מוכיחה שהמשתמש מנוע מלגשת ישירות לקבצים אם מסרו לו מפתחות אחסון. הפעלה ארגונית דורשת זהויות נפרדות, TLS, ניהול סודות והרשאות אחסון מתאימות.

הזרימה מדגימה Kafka → Flink → Iceberg. היא אינה משתמשת ב־Confluent Cloud או Tableflow ואינה משנה את הגדרות המחברות הקיימות.

## מקורות לגרסאות ולממשקים

- [Polaris 1.9.1](https://polaris.apache.org/releases/1.9.1/)
- [Management API OpenAPI, תג 1.9.1](https://github.com/apache/polaris/blob/apache-polaris-1.9.1/spec/polaris-management-service.yml)
- [אתחול PostgreSQL הרשמי](https://github.com/apache/polaris/blob/apache-polaris-1.9.1/site/content/guides/jdbc/docker-compose-bootstrap-db.yml)
- [Flink עם Polaris](https://polaris.apache.org/guides/flink/)
- [Trino עם Polaris](https://polaris.apache.org/guides/trino/)
- [Trino 484 Iceberg connector](https://trino.io/docs/484/connector/iceberg.html)
- [Iceberg 1.9.2 Flink](https://iceberg.apache.org/docs/1.9.2/flink/)

</div>
