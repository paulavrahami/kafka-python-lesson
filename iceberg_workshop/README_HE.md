# מעבדות Apache Iceberg — עשר מחברות לימוד עיקריות

החבילה כוללת הסברים בעברית, קוד Python ו־SQL, נתונים סינתטיים, תוצאות צפויות, בדיקות ותירגול. המחברות משתמשות באירועי פניות למוקד תמיכה כדי לחבר בין פורמט קובץ, זרם אירועים וטבלת Iceberg.

**גרסת סביבת הלימוד: Python 3.13.12.** גרסאות ספריות Python מקובעות ב־`requirements.txt`. גרסאות Docker, Flink ומחברי Java מקובעות בנפרד בתיקיית `local_stack`. אלה גרסאות שנבחרו למעבדה; אין כאן טענה שהן הגרסאות האחרונות.

למחברות ההמשך: [Polaris — הוראות הרצה נפרדות](POLARIS_QUICKSTART_HE.md), [Cube מעל Doris — הוראות הרצה](CUBE_DORIS_QUICKSTART_HE.md), [מגשי נתונים בנקאיים והרשאות — מדריך](BANK_DATA_PRODUCTS_QUICKSTART_HE.md), [Ontop עם הרחבת Gradio אופציונלית — מדריך](ONTOP_DORIS_QUICKSTART_HE.md), ו־[Superset מעל Cube — מדריך](SUPERSET_CUBE_QUICKSTART_HE.md). מחברות 5–8 ו־10 תומכות ב־Python 3.12 ומעלה ואינן מחייבות kernel בשם או בגרסת patch מסוימים; מחברת 09 בודקת Python 3.12 או 3.13.

## מה כוללת כל מחברת?

| מחברת | המוקד | תוצרים מעשיים | שירותים נוספים |
|---|---|---|---|
| `01_file_formats_HE.ipynb` | CSV, JSON, JSONL, Avro, Parquet ו־ORC | שישה סבבי כתיבה וקריאה, בדיקות סכמה, מבנה Parquet, מדידות גודל וזמן, projection ו־filtering | אין, לאחר התקנת חבילות |
| `02_local_kafka_flink_iceberg_HE.ipynb` | Kafka → Flink → Iceberg מקומי | SQL Gateway, מפיק JSON, ניקוי נתונים, checkpoints, שתי אצוות, snapshots וקריאה דרך PyIceberg | Docker Desktop / Docker Engine + Compose v2 |
| `03_confluent_kafka_flink_iceberg_HE.ipynb` | Kafka ו־Flink ב־Confluent Cloud, עם Tableflow | Avro ו־Schema Registry, שאילתת Flink רציפה, topic מעובד, פרסום Iceberg וקריאה מ־REST Catalog | חשבון Confluent Cloud, הרשאות ומפתחות שירות |
| `04_advanced_iceberg_HE.ipynb` | פעולות מתקדמות ב־Iceberg | Partitioning ו־evolution, שינוי סכמה, time travel, upsert/delete, branches/tags, rollback ושכתוב קבצים | אין, לאחר התקנת חבילות |
| `05_polaris_multi_engine_HE.ipynb` | קטלוג Polaris משותף לשני מנועים | כתיבת Flink מ־Kafka, שאילתות Flink ו־Doris, snapshots ובדיקת הרשאת קריאה בלבד | Docker Desktop / Docker Engine + Compose v2; סביבה נפרדת |
| [06_cube_doris_semantic_layer_HE.ipynb](06_cube_doris_semantic_layer_HE.ipynb) | שכבה סמנטית ומונחים ארגוניים בעברית | Cube מעל Doris; מדדים, SQL שנוצר והשוואה ל־Python ול־Doris בשתי אצוות | בסיס Polaris ופרויקט Cube נפרד; ללא חשבון ענן |
| [07_cube_bank_data_products_HE.ipynb](07_cube_bank_data_products_HE.ipynb) | מגשי נתונים בנקאיים ללא סינון לפי מנהל | לקוחות, פיקדונות, הלוואות, שירות, נציגים ומנהלים; קטלוג מורשה, MCP וצ׳אט | בסיס Docker ופרויקט Cube ייחודיים לריצה; נתונים סינתטיים |
| [08_cube_branch_permissions_HE.ipynb](08_cube_branch_permissions_HE.ipynb) | הרשאות מנהלי סניפים | התחברות Gradio, JWT, סינון שורות ב־Cube ובדיקת בקשות לסניף אחר | עצמאית ממחברת 7; לכל מנהל זהות נפרדת |
| [09_ontop_doris_virtual_graph_HE.ipynb](09_ontop_doris_virtual_graph_HE.ipynb) | סמנטיקה, אונטולוגיה וגרף ידע וירטואלי | SPARQL מול SQL, קשרי לקוח–נציג–מנהל, הסקה ושינוי חי של פיקדון; הרחבת Gradio בעברית | לחי Docker Linux amd64 ו־JDK 21 או 25; הבסיס ללא Cube או LLM, הצ׳אט דורש תלויות נפרדות ו־OpenAI |
| [10_superset_cube_dashboard_HE.ipynb](10_superset_cube_dashboard_HE.ipynb) | דשבורד Superset מעל המודל העסקי | PostgreSQL SQL API, מדדים עם MEASURE, נתוני תרשימים ורעננות | בסיס Polaris ופרויקט Superset/Cube נפרד; ללא חשבון ענן |

אפשר ללמד לפי הסדר 1–10. **המספור עודכן: Ontop עבר מ־10 ל־09, ו־Superset עבר מ־09 ל־10.** מחברת 09 מוסיפה גרף ידע וירטואלי ואונטולוגיה מעל Doris, עם סביבת בנק עצמאית; [הכנות והרצה](ONTOP_DORIS_QUICKSTART_HE.md). מחברת 5 ממשיכה את התפיסה של מחברת 2, אך יוצרת תשתית ונתונים נפרדים ואינה תלויה בכך שה־stack הישן פועל. מחברת 6 מוסיפה Cube לשירותי הבסיס של 5, ויוצרת topic וטבלת ניסוי חדשים; אין צורך להריץ קודם את מחברת 5. מחברת 7 מרחיבה את המודל למגשי נתונים בנקאיים, מחברת 8 מוסיפה הרשאות לפי מנהל סניף, ומחברת 10 מציגה צריכת מדדי Cube באמצעות Superset. כל אחת מהן יכולה להקים את סביבתה ללא הרצה מוקדמת של המחברת הקודמת. אפשר גם להריץ את 1 ואת 4 ברצף כדי לתרגל קבצים וטבלאות מקומיות לפני הקמת שירותי ההזרמה. מחברת 4 עצמאית ואינה דורשת שתוצרי 2 או 3 כבר קיימים.

## התקנה ב־Windows עם UV ו־Cursor

1. חלצו את קובץ ה־ZIP לתיקייה מקומית. יש לשמור את מבנה החבילה: המחברות, `requirements.txt` ותיקיית `local_stack` נמצאים באותה תיקייה.
2. התקינו UV אם הוא אינו זמין, לפי [הוראות ההתקנה הרשמיות](https://docs.astral.sh/uv/getting-started/installation/).
3. פתחו את התיקייה ב־Cursor. פתחו טרמינל PowerShell בתוך אותה תיקייה והריצו:

```powershell
uv python install 3.13.12
uv venv --python 3.13.12 .venv
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
.\.venv\Scripts\python.exe -m ipykernel install --user --name iceberg-labs-313 --display-name "Python 3.13.12 - Iceberg Labs"
```

4. פתחו מחברת ובחרו ב־**Select Kernel** את `Python 3.13.12 - Iceberg Labs`, או את `.venv\Scripts\python.exe`. אם העורך מבקש תמיכת Python/Jupyter, התקינו את ההרחבות המתאימות דרך העורך.
5. הריצו תחילה את תא בדיקת הסביבה. ודאו שהוא מציג את Python ואת גרסאות הספריות מהסביבה שבחרתם. לאחר מכן הריצו תאים מלמעלה למטה.

אפשר להשתמש גם ב־JupyterLab מאותה סביבה:

```powershell
.\.venv\Scripts\python.exe -m jupyterlab
```

הפקודות אינן דורשות הפעלת `Activate.ps1`, ולכן אין צורך לשנות את מדיניות הרצת הסקריפטים של PowerShell. בחירת interpreter בטרמינל ובחירת kernel במחברת הן שתי פעולות נפרדות.

ב־Linux או macOS השתמשו בנתיב `.venv/bin/python`:

```bash
uv python install 3.13.12
uv venv --python 3.13.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt
.venv/bin/python -m ipykernel install --user --name iceberg-labs-313 --display-name "Python 3.13.12 - Iceberg Labs"
.venv/bin/python -m jupyterlab
```

מקור: [UV עם Jupyter ו־kernels](https://docs.astral.sh/uv/guides/integration/jupyter/).

## מחברת 1 — מה לבדוק בזמן השיעור

המחברת מייצרת 36,000 רשומות סינתטיות וחוזרת עם אותם נתונים בכל פורמט. בדיקות ההשוואה מתייחסות לערכים ולסכמה, לרבות null, ולא רק למספר השורות.

תרגילי הליבה כוללים:

- ההבדל בין קובץ Avro Object Container לבין הודעת Avro ב־Kafka עם Schema Registry.
- הוספת שדה עם default בסכמת הקורא של Avro.
- Row groups, column chunks וסטטיסטיקות בקובץ Parquet.
- קריאת עמודות נבחרות וסינון טווח זמן.
- השוואה בין נתונים מסודרים בזמן לבין אותם נתונים לאחר ערבוב.
- השוואה מבוקרת בין dictionary encoding לבין דחיסה, ומדידות חוזרות של זמן קריאה.

מספר קבוצות השורות שעשויות להתאים למסנן אינו מדידה של מספר הבתים שנקראו בפועל. גם זמני הריצה והיחסים בין גדלי הקבצים הם תוצאות של הדוגמה, סביבת ההרצה והאפשרויות שנבחרו; הם אינם דירוג אוניברסלי של פורמטים.

כל ריצה יוצרת תיקייה חדשה תחת `lab_outputs` כברירת מחדל. אפשר לשנות את תיקיית האב באמצעות `ICEBERG_LAB_OUTPUT_DIR`. הנתונים והתוצאות נוצרים מקומית מתוך המחברת; אין קובץ נתונים חיצוני שחסר בחבילה.

## מחברת 2 — הפעלת Kafka, Flink ו־Iceberg מקומית

בתחילת המחברת מופיע `RUN_LIVE_LOCAL = False`. במצב זה נבדקים נתוני הדוגמה ומוכנים משפטי SQL, בלי הפעלת שירותים. התאים החיים מדווחים `SKIPPED LIVE`.

להרצה חיה:

1. הפעילו Docker Desktop עם Linux containers ו־Compose v2. כ־8GB המוקצים ל־Docker הם נקודת פתיחה מעשית למעבדה. יש צורך ברשת בזמן הבנייה הראשונה.
2. ודאו שהפורטים `29092`, `8081`, `8083`, `8181`, `19000`, `19001` פנויים.
3. שנו במחברת את `RUN_LIVE_LOCAL` ל־`True`. ברירת המחדל מפעילה את ה־stack אוטומטית.
4. הריצו לפי הסדר. המחברת תמתין לזמינות השירותים, תיצור topic ו־namespace ייחודיים, תגיש משימת Flink ותשלח שתי אצוות.
5. השוו את הנתונים שנקראו מ־Iceberg לתוצאה הצפויה. האצווה הראשונה משאירה שני אירועים; המצב הסופי מכיל חמישה אירועים תקינים מתוך תשע הודעות קלט.

MinIO נבנה מתג מקור רשמי מקובע. הבנייה הראשונה כוללת הורדת תלויות Go ועשויה להימשך מספר דקות. יומני הבנייה נשמרים בתיקיית תוצאות הריצה. אפשר להפעיל את `local_stack/compose.yaml` מראש, ואז לשנות `START_STACK_AUTOMATICALLY` ל־`False`.

בדיקת הצלחה חיה מחייבת **משימת Flink במצב RUNNING, checkpoint שהושלם, snapshot שפורסם ושורות זהות לתוצאה הצפויה**. מצב FINISHED של פעולת SQL Gateway מציין שהגשת ה־SQL הסתיימה; הוא אינו אומר שמשימת ההזרמה הרציפה הסתיימה.

תא הסיום מבטל את משימת המעבדה וסוגר session. עם `STOP_STACK_AT_END=True` הוא גם עוצר את שירותי ה־Compose. העצירה שומרת את ה־volumes; היא אינה מוחקת טבלאות, topics או קבצים. אם תא קודם נכשל לאחר שהמשימה התחילה, הריצו את תא הסיום לפני התחלת ריצה חדשה.

פרטים, גרסאות ופקודות ידניות נמצאים ב־`local_stack/README_HE.md`. אין צורך ב־PyFlink או בהתקנת Java על המחשב שמריץ את המחברת: Java ו־Flink פועלים בקונטיינרים.

החיבור המקומי ל־Kafka משתמש ב־`127.0.0.1:29092` וב־`broker.address.family=v4`, גם ב־AdminClient וגם ב־Producer. לאחר יצירת ה־Topic ולפני כל אצווה נבדקים ה־Leader וה־ISR של המחיצה. דוחות המשלוח נשמרים בתיקיית תוצאות הריצה כ־`kafka_batch_1.json` ו־`kafka_batch_2.json`.

אם מתקבל `_MSG_TIMED_OUT`, אין להסיק מ־`remaining=0` שהמשלוח הצליח או שהודעות לא נשמרו. השאירו את ה־kernel פתוח ואל תריצו שוב את האצווה. הוראות אבחון, ניקוי ועדכון מ־Git נמצאות בסעיף **Kafka: חיבור Windows, מוכנות Topic ושגיאות מסירה** ב־[הוראות הסביבה המקומית](local_stack/README_HE.md).

## מחברת 3 — המסלול ב־Confluent Cloud

המסלול המודגם הוא:

**Python/Avro → raw Kafka topic → managed Flink → curated Kafka topic → Tableflow → Iceberg REST Catalog → PyIceberg.**

Flink מבצע את העיבוד וכותב ל־Kafka. Tableflow מפרסם את הטבלה. טבלת Tableflow מיועדת כאן לקריאה חיצונית; פעולות השינוי המתקדמות של מחברת 4 מתבצעות בקטלוג המקומי העצמאי שלה. מקור: [Tableflow overview](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html).

הדוגמה תומכת ב־AWS וב־GCP עם רשת ציבורית ו־Confluent Managed Storage. השתמשו במשאבים קיימים מתאימים. היא כוללת הוראות קונסולה מפורשות ולא יוצרת חשבון, אשכול או compute pool. שמות האזורים תלויים בספק: למשל AWS ‏`us-east-1` לעומת GCP ‏`us-east1`; בדקו [זמינות Flink ו־Tableflow באזור](https://docs.confluent.io/cloud/current/get-started/regions.html).

1. בחרו environment עם Kafka ו־Schema Registry, ו־Flink compute pool באותו environment, ספק ענן ואזור נתמך של Kafka. גם מפתח Flink חייב להיות scoped לאותו ספק ואזור.
2. הפעילו את אשף ההגדרה המקומי לפי [מדריך Confluent](CONFLUENT_SETUP_HE.md). מתוך `iceberg_workshop` ב־PowerShell: `.\.venv\Scripts\python.exe .\setup_confluent.py`, ואחר כך אותה פקודה עם `--check`. האשף שומר `.env.confluent` ומסתיר את הזנת המפתחות. דרושים מפתחות נפרדים של Kafka, Schema Registry, Flink ו־Tableflow; בדיקת `--check` בודקת שלמות ופורמט מקומית בלבד. היא אינה פונה לחשבון או יוצרת משאבים.
3. שנו `RUN_LIVE_CLOUD` ל־`True`. כאשר רוצים שהמחברת תיצור את שתי טבלאות/טופיקי ההדגמה, הגדירו גם `ALLOW_CREATE_DEMO_TABLES=True` בהתאם להנחיות התא. שמות הריצה ייחודיים.
4. התקדמו בשלבים: יצירת טבלאות, שליחת האצווה הראשונה, הפעלת Tableflow על הטופיק המעובד בקונסולה, ואז קריאת הטבלה.
5. המתינו לפרסום. תום חלון ההמתנה אינו הוכחה לאובדן נתונים; אם Tableflow עדיין מתכונן, בדקו את הסטטוס והריצו מחדש את תא התצפית, בלי לשלוח שוב את אותה אצווה.
6. לאחר קליטת שני האירועים הראשונים, שלחו את האירוע השלישי ובדקו מצב חדש וקריאה של המצב ההיסטורי, אם הוא עדיין נשמר.
7. בסיום השתמשו בשלב העצירה ובצעו את הוראות הניקוי שבמחברת. `ALLOW_STOP_STREAM=True` מאפשר את פעולת עצירת ה־statement המסוימת. סגירת המחברת אינה עוצרת שירותי ענן או חיובים.

המחברת מוצאת את קובץ ההגדרות גם כש־Cursor פתוח בשורש הפרויקט. היא מדפיסה את הנתיב שנבחר ושמות של משתני סביבה לא־ריקים שגוברים עליו, בלי להציג ערכים. אפשר לבחור קובץ במפורש דרך `ICEBERG_CONFLUENT_ENV_FILE`.

התבנית משתמשת בדוגמת AWS כברירת מחדל. עבור GCP הזינו `CONFLUENT_CLOUD=gcp` ואזור מתאים כמו `us-east1`, והעתיקו את כתובות השירותים האמיתיות. האשף אינו מתרגם אזורים או משכתב כתובות כשמשנים ספק ענן.

Managed Storage משתמש ב־S3 ב־AWS וב־GCS ב־GCP. ההרשאות לאחסון מתקבלות מהקטלוג כ־vended credentials; אין צורך במפתחות AWS, בקובץ GCP service-account JSON או ב־`gcloud auth`. אין להעביר מפתח של שירות אחד לשדה המיועד לשירות אחר. אין להכניס את `.env.confluent` ל־Git או לפרסם את תוכנו. מקור: [אחסון Tableflow](https://docs.confluent.io/cloud/current/topics/tableflow/concepts/tableflow-storage.html).

ב־GCP המחברת מגדירה ללקוח האחסון תקציב retries של 20 שניות. זו מגבלה על ניסיונות חוזרים, ולא מגבלת זמן קשיחה לסריקה כולה; קריאה שכבר התחילה יכולה לחרוג מחלון התצפית. [PyArrow GcsFileSystem](https://arrow.apache.org/docs/python/generated/pyarrow.fs.GcsFileSystem.html).

אם משתמשים בחשבון קורס שכבר מורשה לקידומת `flink_lab_`, אפשר להגדיר `DEMO_TOPIC_PREFIX=flink_lab_iceberg3` במקום להרחיב הרשאות. שמות ה־statements במחברת מתחילים ב־`flinklab-iceberg3-`, ולכן מזהי הטרנזקציות תואמים גם לקידומת `_confluent-flink_flinklab-`. יש לבדוק שההרשאות הקיימות אכן שייכות לחשבון שמחזיק במפתח Flink. מקור: [מבנה Transactional IDs](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/flink-rbac.html#transaction-id-structure-and-uniqueness).

## מחברת 4 — מה מתקדם כאן?

המחברת יוצרת קטלוג SQLite וקובצי Iceberg/Parquet מקומיים בתיקיית ריצה חדשה. היא מדגימה בפועל:

- אותן 960 רשומות בטבלה ללא חלוקה, בטבלה המחולקת לפי יום ובטבלה המחולקת לפי יום ו־bucket של `ticket_id`.
- Hidden Partitioning: המסנן מתייחס לשדות העסקיים, ו־Iceberg משתמש בהגדרת החלוקה לתכנון הקריאה.
- Partition evolution מיום לשעה, ללא שכתוב הקבצים הישנים; כתיבה נוספת יוצרת קבצים עם הגדרת החלוקה החדשה.
- שינוי שם של עמודה תוך שמירת מזהה השדה, והוספת עמודה אופציונלית.
- Time travel וההבדל בין הסכמה ההיסטורית לסכמה הנוכחית בממשק PyIceberg שנבדק.
- כתיבה ראשונה בסכמה החדשה, upsert של אירוע קיים והוספת אירוע חדש, ולאחר מכן מחיקה.
- tag לנתוני אימון, branch לניסוי, כתיבה לענף בלבד, rollback והחזרת המצב הנוכחי.
- שמונה כתיבות קטנות, שכתוב לימודי של 320 רשומות לקובץ קטן במספרו, והשוואת תוכן לפני ואחרי.
- פקיעת snapshots שאינם מוגנים, אימות ההגנה של tag, והבחנה בין הסרת הפניות במטא־נתונים לבין מחיקת קבצים פיזיים.

דוגמת השכתוב משתמשת ב־`overwrite` על טבלת תרגול קטנה שנכנסת לזיכרון. היא אינה פעולת compaction לפרודקשן. בסוף נשמרים `training_features.csv` ודוח JSON עם מזהי snapshot, סכמה וחלוקה, בתיקייה תחת `lab_runs/04_advanced`.

## מחברת 5 — Polaris ושני מנועי שאילתות

המשימה מוסיפה קטלוג Polaris לסביבת Kafka, Flink ו־Iceberg. Flink כותב אירועים מה־topic לטבלת Iceberg, ואז גם Flink במצב batch וגם Doris קוראים את אותה טבלה. אצווה נוספת יוצרת מצב טבלה חדש; המחברת משווה תוצאות ומדגימה זהות המורשית לקריאה אך לא לכתיבה בקטלוג.

ה־stack משתמש בפרויקט Compose, ברשת, בפורטים ובנתונים נפרדים ממחברת 2. את הוראות ההתקנה, הפעלת Docker, בחירת kernel, ברירות המחדל הבטוחות ואבחון התקלות תמצאו ב־[POLARIS_QUICKSTART_HE.md](POLARIS_QUICKSTART_HE.md). אין צורך במפתחות Confluent.

בדיקת RBAC במעבדה מאמתת גישה דרך הקטלוג. כאשר מוגדרים מפתחות MinIO מקומיים ללקוחות, היא אינה מוכיחה שאי אפשר לעקוף את הקטלוג בגישה ישירה לאחסון.

## מחברת 6 — Cube ושפה ארגונית משותפת

המחברת מוסיפה מודל סמנטי מעל Doris. הלקוח מבקש „מספר אירועים תקינים” ו„מספר פניות ייחודיות באירועים”, ו־Cube מתרגם את הבקשה ל־SQL על טבלת Iceberg החיצונית. המודל כולל שמות ותיאורים בעברית; המחברת קוראת אותם מה־API ומציגה מילון מונחים.

נבדקות שלוש שאילתות מול Python ומול SQL ישיר ב־Doris. אחרי אצווה שנייה נבדקים snapshot חדש, מדדים מעודכנים ואותו מופע Cube. הנתונים הם אירועים שהתקבלו, ולכן 5 אירועים מייצגים 4 פניות ייחודיות; אין להסיק מהם את מספר הפניות הפתוחות כעת. התרגיל מדגים גם מדוע ספירות ייחודיות בקבוצות חופפות אינן מתחברות לסך הכול.

Cube רץ בפרויקט נפרד ומתחבר ל־Doris באמצעות MySQL driver. זהו ניסוי תאימות לשאילתות שבתרגיל, ולא מחבר Doris ייעודי ורשמי. הוראות ההפעלה, בחירת kernel, ניקוי והיקף האימות: [CUBE_DORIS_QUICKSTART_HE.md](CUBE_DORIS_QUICKSTART_HE.md). ברירת המחדל `RUN_LIVE_CUBE=False` אינה מפעילה Docker או רשת.

## מחברת 7 — מגשי נתונים בנקאיים

המחברת טוענת נתונים סינתטיים של שני סניפים לשש טבלאות Iceberg באמצעות Flink batch. Cube מציג חמישה מגשי נתונים עסקיים ושתי תצוגות היררכיה, ו־Gradio מציג קטלוג ושאלות בשפה טבעית דרך MCP. במצב זה זהות `demo_all` רואה את שני הסניפים. הוראות הרצה וניקוי: [מדריך מגשי הנתונים](BANK_DATA_PRODUCTS_QUICKSTART_HE.md).

## מחברת 8 — הרשאות מנהלי סניפים

אותם מגשי נתונים נבדקים תחת שני מנהלים שנכנסים ל־Gradio עם זהויות נפרדות. השרת מנפיק JWT לפי ההתחברות, ו־Cube אוכף את הסניף בכל בקשה; טקסט השאלה אינו משנה את ההרשאות. המחברת כוללת בדיקות של בקשות ללקוח מסניף אחר. בסעיף 9א מפעיל המחברת משווה יתרות פיקדונות והלוואות בתרשים עמודות באמצעות שתי קריאות MCP, כל אחת בזהות מנהל אחרת, בלי לשנות את הרשאות המשתמשים בצ׳אט. ההרצה עצמאית ממחברת 7; מומלץ לנקות את סביבת 7 לפני שמקימים את 8 כדי לפנות משאבי Docker.

## מחברת 09 — Ontop, אונטולוגיה ושאלות בעברית

המחברת זמינה בענף `main` ומקימה סביבת בנק עצמאית. להתקנה משותפת של מחברות 09–10 ב־Windows, ראו [מדריך ההתקנה וההרצה](INSTALL_NOTEBOOKS_09_10_HE.md). המסלול הבסיסי מלמד RDF, מיפוי ואונטולוגיה, משווה שאילתות SPARQL ל־SQL ולערכי ייחוס, ומוכיח שינוי חי ללא העתקת הנתונים למאגר RDF. אין צורך ב־Cube, ב־LLM או במפתח API למסלול זה. ברירות המחדל `RUN_LIVE_ONTOP=False`, `ENABLE_NATURAL_LANGUAGE=False` ו־`LAUNCH_GRADIO=False` משאירות Docker, רשת וטעינת הגדרות OpenAI כבויים.

לאחר השאילתות והשינוי החי, ולפני הניקוי, אפשר לפתוח **ממשק Gradio בעברית**. מתקינים בנפרד `ontop_bank_poc/chat_requirements.txt` באותו kernel ומתחילים ריצה חדשה עם שלושת הדגלים ב־`True`. המפתח נקרא באמצעות `cube_stack.settings.load_openai_settings(WORKSHOP_DIR)` לפי קדימות של משתני תהליך, `iceberg_workshop/.env`, ואז `.env` שבשורש המאגר. מציגים רק `public_context()`; מפתח אינו נכתב למחברת. בלי מפתח הממשק מציג הודעה ומאפשר לעיין באונטולוגיה ובמיפוי.

שאלת נתונים רגילה כוללת שתי קריאות למודל: תכנון SPARQL לפי הקטלוג, ואז ניסוח תשובה על סמך התוצאה החיה. הביצוע עובר דרך Ontop ו־Doris; הממשק חושף את SPARQL ואת השורות. SQL מוצג רק לאחר סימון אפשרות הצגת SQL בממשק, שכבויה כברירת מחדל. הבחירה מוסיפה קריאת reformulate ל־Ontop; אם לא מתקבל SQL, מופיעה אזהרה והשורות נשארות זמינות. לדוגמה, שואלים „מה יתרת הפיקדונות בכל סניף?” ומשווים לתוצאה שלאחר השינוי: **20,123.45 ILS בסניף 101**. שאלות הסבר והבהרה מסומנות בנפרד מתשובה חיה. בדיקות עם OpenAI מדומה אינן מעידות על קריאה אמיתית למודל.

פתחו את הממשק בתוך המחברת או בכתובת localhost המודפסת. Run All משאיר את השירותים פעילים רק כאשר ממשק הצ׳אט עדיין פועל. בסיום הגדירו **`CLEANUP_NOW=True` בתא הניקוי** והריצו אותו כדי לסגור את Gradio ואז את המעבדה. אם הרצה קודמת כבר ניקתה את ה־endpoint, נדרשים Restart Kernel וריצה חדשה מלמעלה. הרשאות מנהלי הסניפים של מחברת 08 אינן מועתקות לחיבור Ontop; זהו ניסוי מקומי לשני הסניפים. [עדכון מ־Git, התקנה והפעלה צעד אחר צעד](ONTOP_DORIS_QUICKSTART_HE.md).

## מחברת 10 — Superset מעל המדדים של Cube

המחברת יוצרת דשבורד אמיתי דרך ה־API של Superset. שני המדדים נשענים על `MEASURE(event_count)` ו־`MEASURE(ticket_count)`, והכותרות בעברית נקראות מהמודל של Cube. בדיקת הנתונים משתמשת בתרשימים השמורים עצמם ומשווה את תוצאותיהם ל־Cube, ל־Doris ולחישוב Python בשתי אצוות.

ברירת המחדל `RUN_LIVE_SUPERSET=False` מציגה תכנון בלבד. בריצה חיה הדשבורד נשאר זמין לעיון עד להפעלת תא הניקוי. הוראות מלאות: [מדריך Superset ו־Cube](SUPERSET_CUBE_QUICKSTART_HE.md).

## מה נבדק בעת הכנת מחברות 1–4?

בעת הכנת החבילה המקורית הבדיקות בוצעו ב־Linux עם Python 3.13.12 והגרסאות שב־`requirements.txt`. כל תאי הקוד במסלולי ברירת המחדל הורצו לפי הסדר, באמצעות IPython בתוך תהליך אחד. מחברות 2 ו־3 עודכנו מאז; תוצאות ההרצה הישנות שלהן נוקו, וקובצי האימות שלהן מתעדים את בדיקת הגרסה המעודכנת. בדיקות `assert` נעצרות בכשל ואינן מוחלפות בתוצאות מדומות.

| בדיקה | היקף |
|---|---|
| מחברת 1 | כתיבה/קריאה מקומית אמיתית של כל ששת הפורמטים, בדיקות תוכן, סכמה, filtering, metadata ומדידות |
| מחברת 2 | מסלול הכנה מקומי, נתונים צפויים, יצירת SQL, מבנה YAML וקוד; בדיקה של כתובות תלויות ומקורות התמונות |
| מחברת 3 | מסלול הכנה מקומי, דוגמאות Avro, SQL ומנגנוני תצורה; ללא פנייה לחשבון ענן |
| מחברת 4 | פעולות Iceberg אמיתיות, לרבות כתיבות, שינויי מטא־נתונים, קריאות היסטוריות ותחזוקה מקומית |

**הרצת Docker מקצה לקצה והרצת Confluent Cloud לא בוצעו בסביבת ההכנה**, שאינה כוללת Docker או מפתחות ענן. גם ממשק Jupyter בדפדפן וב־Cursor על Windows לא נבדק כאן: סביבת ההכנה חוסמת פתיחת sockets של Jupyter, ולכן הקוד נבדק באמצעות הרצה ישירה של תאי IPython. עבור חבילות הליבה הבינאריות נבדקה זמינות wheels המתאימים ל־Windows x64 ו־Python 3.13; אין בכך תחליף להרצה על מחשב הסטודנט.

קובצי `validation/*.json` מתעדים מספר תאים, גרסת Python, משך הרצה והיקף הבדיקה. הזמנים שם מתארים את הרצת הבדיקה המקומית, ולא את משך הקמת Docker, זמני הענן או משך השיעור.

## תקלות נפוצות

| תסמין | מה לבדוק |
|---|---|
| `ModuleNotFoundError` | שהתקנתם `requirements.txt` בסביבה שנבחרה גם כ־kernel |
| גרסת Python שונה | בחרו את `.venv` או את `iceberg-labs-313`, והפעילו Restart Kernel |
| מחברת 2 אינה מוצאת `local_stack` | חלצו את כל החבילה, פתחו את התיקייה המלאה והריצו ממנה |
| Docker מתעכב בבנייה | בדקו את יומן הריצה, גישת הרשת וזיכרון Docker; הבנייה הראשונה של MinIO מורידה תלויות |
| Kafka זמין ב־Docker אך לא למחשב | המחשב משתמש ב־`127.0.0.1:29092` וב־IPv4; Flink משתמש ב־`kafka:9092` בתוך Docker. בדיקת healthy אינה מאמתת מסירה מהמחשב |
| `Delivery incomplete` או `_MSG_TIMED_OUT` במחברת 2 | שמרו את דוח `kafka_batch_1.json` ואת לוגי Kafka. אל תאפסו `SENT_BATCHES`; הפעילו cleanup לפני ריצה חדשה, לפי הוראות `local_stack/README_HE.md` |
| אין שורות ב־Iceberg המקומי | בדקו מצב job, שגיאות Flink, checkpoints ו־commit; הגשת SQL לבדה אינה מספיקה |
| Confluent מחזיר 401 או 403 | בדקו סוג מפתח, אזור, מזהי environment/cluster והרשאות לאותו שירות |
| Tableflow אינו מציג טבלה | ודאו שהופעל על הטופיק המעובד ושיש schemas גם למפתח וגם לערך; בדקו את הסטטוס בקונסולה |
| כפילויות לאחר משלוח חוזר | התחילו ריצה חדשה עם שמות חדשים; idempotence של producer אינו מזהה כל שליחה חוזרת של אירוע עסקי |
| שינוי מחיצות לא שינה קבצים קיימים | זו התנהגות התרגיל: partition evolution הוא שינוי מטא־נתונים; כתיבה ושכתוב הם פעולות נפרדות |

## מקורות

לכל מחברת יש הפניות ליד ההסברים ורשימת מקורות. נקודות הכניסה העיקריות:

- [Apache Parquet](https://parquet.apache.org/docs/)
- [Apache Avro specification](https://avro.apache.org/docs/current/specification/)
- [Apache ORC](https://orc.apache.org/docs/)
- [Iceberg partitioning](https://iceberg.apache.org/docs/latest/partitioning/)
- [Iceberg evolution](https://iceberg.apache.org/docs/latest/evolution/)
- [PyIceberg API](https://py.iceberg.apache.org/api/)
- [Flink 1.20 SQL Gateway](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql-gateway/overview/)
- [Confluent Tableflow](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html)
- [Apache Polaris](https://polaris.apache.org/)
- [Polaris עם Flink](https://polaris.apache.org/guides/flink/)
- [Polaris עם Doris](https://doris.apache.org/docs/4.x/lakehouse/metastores/iceberg-rest/#example-configurations)
- [סרטון Polaris שנבחר לשיעור](https://www.youtube.com/watch?v=hImJk7DCbSE)
- [סרטון הפתיחה שנמסר לקורס](https://www.youtube.com/watch?v=KLFadWdomyI&list=PLw2SS5iImhETC2AL13rLdkNgdgRBWIcKj&index=1)

קישור הסרטון ניתן כהפניה; המחברות אינן מציגות תמלול או סיכום מאומת שלו.
