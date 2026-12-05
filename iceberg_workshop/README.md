# Apache Iceberg — מעבדות AI Engineering

ארבע מחברות לימוד עם הסברים בעברית, דוגמאות Python ו־SQL, נתונים סינתטיים ופלטי הרצה.

**להתחלה: [מדריך ההתקנה והמעבדות בעברית](README_HE.md).**

## הורדה וסביבה נפרדת לסדנה

```powershell
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson/iceberg_workshop
uv python install 3.13.12
uv venv --python 3.13.12 .venv
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
```

תיקיית `.venv` נוצרת בתוך `iceberg_workshop`. לבחירת kernel ב־Cursor או להפעלת JupyterLab, המשיכו לפי [המדריך המלא](README_HE.md). ב־Linux או macOS השתמשו ב־`.venv/bin/python` במקום הנתיב של Windows.

## המחברות

| מחברת | נושא | תשתית |
|---|---|---|
| [01 — פורמטי קבצים](01_file_formats_HE.ipynb) | CSV, JSON, JSONL, Avro, Parquet ו־ORC; סכמה, קידוד, דחיסה וקריאה סלקטיבית | Python מקומי |
| [02 — Kafka, Flink ו־Iceberg מקומיים](02_local_kafka_flink_iceberg_HE.ipynb) | שתי אצוות, טרנספורמציה רציפה, checkpoints ו־snapshots | Docker; [קובצי הסביבה](local_stack/README_HE.md) |
| [03 — Confluent Cloud](03_confluent_kafka_flink_iceberg_HE.ipynb) | Kafka, Flink, Schema Registry ו־Tableflow לטבלת Iceberg | חשבון ושירותי Confluent Cloud |
| [04 — Iceberg מתקדם](04_advanced_iceberg_HE.ipynb) | Partitioning ו־evolution, שינוי סכמה, time travel, upsert/delete ותחזוקת קבצים | Python מקומי; עצמאית ממחברות 2–3 |

## מה אומת בפועל

[דוחות הבדיקה המצורפים](validation/) מתעדים הרצה של **84 תאי קוד ב־Python 3.13.12**, באמצעות IPython בתוך תהליך, ללא שגיאות.

- במחברות 1 ו־4 הורצו בפועל כתיבה, קריאה ופעולות בטבלאות מקומיות, כולל בדיקות התוצאות.
- במחברות 2 ו־3 הורץ המסלול שאינו מפעיל שירותים. **האינטגרציה החיה עם Docker או Confluent Cloud לא הורצה בסביבת ההכנה**; ברירת המחדל משאירה אותה כבויה.
- Jupyter transport לא נבדק במארח ההכנה, בשל מגבלת sockets. פלטי המחברות נלכדו מהרצת קוד אמיתית דרך IPython.

למעבדה חיה, פעלו לפי ההכנות והדגלים המתוארים בכל מחברת וב־README_HE.md. קובץ `.env.confluent.example` מכיל placeholders בלבד; את המפתחות האישיים מזינים בקובץ המקומי המתואר במדריך.
