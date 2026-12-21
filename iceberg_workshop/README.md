# Apache Iceberg — מעבדות AI Engineering

סדרת מחברות לימוד עם הסברים בעברית, דוגמאות Python ו־SQL, נתונים סינתטיים ובדיקות תוצאות.

**להתחלה: [מדריך ההתקנה והמעבדות בעברית](README_HE.md).**

**מחברות 09–10 ב־`main`: [התקנה והרצה משותפת ב־Windows — Ontop ו־Superset](INSTALL_NOTEBOOKS_09_10_HE.md).**

**חדש — מחברות 07–08:** [מגשי נתונים בנקאיים ללא סינון לפי משתמש](07_cube_bank_data_products_HE.ipynb), ולאחריה [מנהלי סניפים והרשאות גם דרך MCP וצ׳אט](08_cube_branch_permissions_HE.ipynb). שתי מחברות עצמאיות עם לקוחות, פיקדונות, הלוואות, שירות, נציגים ומנהלים; Gradio בעברית, OpenAI מ־`.env`, ומגשים הנאכפים ב־Cube. [התקנה, עדכון מ־Git והרצה](BANK_DATA_PRODUCTS_QUICKSTART_HE.md).

**חדש — מחברת 09 (בענף `main`):** [גרף ידע וירטואלי עם Ontop מעל Doris ו־Iceberg](09_ontop_doris_virtual_graph_HE.ipynb). סמנטיקה ואונטולוגיה מאפס, RDF, מיפויים, SPARQL ו־SQL שנוצר, הסקה ושינוי חי של פיקדון. ברירת המחדל היא מצב לימוד ללא Docker או רשת; המסלול הבסיסי אינו דורש Cube, LLM או Gradio. **הרחבת Gradio אופציונלית** מוסיפה שאלות בעברית דרך OpenAI מעל אותו Ontop חי, עם קטלוג האונטולוגיה, SPARQL, שורות התוצאה ו־SQL לפי בחירה. [התקנה, `.env`, שלושת דגלי ההפעלה וניקוי ב־Windows](ONTOP_DORIS_QUICKSTART_HE.md).

**מטלה 3 — ליגת השירות בבנק:** [דרישות מלאות, ניקוד, הרשאות, בדיקות והגשה ב־Git](ASSIGNMENT_03_BANK_SERVICE_LEAGUE_HE.md). המטלה מחייבת את כל הארכיטקטורה: Kafka, Flink, Iceberg/MinIO, Polaris/PostgreSQL, Doris, Cube, Superset, MCP ו־Gradio/OpenAI. [20 מקרי התחרות המשותפים](assignment_03_bank_service_cases.json). כל מחברות הסדנה כוללות כעת איור ארכיטקטורה רלוונטי; הקוד במחברות הקיימות נשמר.

**להרצה מחדש אחרי התנגשות פורטים — מחברת 5ב:** [Doris ו־Polaris עם בחירת פורטים פנויים](05b_polaris_doris_fresh_start_HE.ipynb). עוצרת ומכינה מחדש רק את פרויקט `ai-polaris-lab`, שומרת נתונים ב־volumes ובוחרת פורטים לכל השירותים לפני יצירת הריצה. ברירת המחדל במחברת זו היא הרצה חיה. [הוראות קצרות ל־Windows ו־Cursor](POLARIS_RESTART_QUICKSTART_HE.md).

**חדש — מחברת 5ג (05c):** [Doris דרך שרת MCP רשמי ו־OpenAI SDK](05c_doris_mcp_openai_HE.ipynb). גילוי כלים וסכמת טבלה, SQL דרך MCP וצ׳אט Gradio בעברית על נתוני Iceberg, עם מפתח מקובץ `.env`. עצמאית, ללא Cube, עם סביבת Python ייעודית `.venv-doris-mcp`. [התקנה, מפתח והרצה](DORIS_MCP_QUICKSTART_HE.md).

**חדש — מחברת 5:** [Polaris ושני מנועי שאילתות](05_polaris_multi_engine_HE.ipynb), עם Kafka, Flink ו־Doris מעל קטלוג משותף. [התחלה מהירה והוראות Windows](POLARIS_QUICKSTART_HE.md). הסביבה מבודדת מה־Docker של מחברת 2 ואינה דורשת חשבון ענן.

**חדש — מחברת 6:** [Cube מעל Doris ו־Polaris](06_cube_doris_semantic_layer_HE.ipynb), עם מונחים ארגוניים בעברית, מדדים, SQL, בדיקת רעננות וצ׳אט Gradio בעברית דרך MCP ו־OpenAI, עם מפתח מקובץ `.env` ולשונית קטלוג מדדים. [הוראות מפתח API וממשק השאלות](CUBE_MCP_QUICKSTART_HE.md). משתמשת בבסיס של מחברת 5 ובפרויקט Cube נפרד. [הוראות הרצה ו־kernel](CUBE_DORIS_QUICKSTART_HE.md). מחברות 5–8 ו־10 תומכות ב־Python 3.12 ומעלה, ללא דרישה לגרסת patch מסוימת.

**חדש — מחברת 10:** [דשבורד Superset מעל Cube](10_superset_cube_dashboard_HE.ipynb). חיבור PostgreSQL SQL API, מדדים עם `MEASURE`, כותרות בעברית ובדיקת נתוני התרשימים מול Cube ו־Doris בשתי אצוות. [הוראות הפעלה וכניסה לדשבורד](SUPERSET_CUBE_QUICKSTART_HE.md).

**למחברת 3 המעודכנת:** פתחו את [המחברת בשם החדש — v2](03_confluent_kafka_flink_iceberg_v2_HE.ipynb) ופעלו לפי [הוראות Windows ו־Cursor הקצרות](NOTEBOOK03_QUICKSTART_HE.md). שמרו אותה בתוך `iceberg_workshop` והשתמשו בקובץ `.env.confluent` הקיים בלי להחליפו. השם החדש מאפשר לשמור עותק ישן שערכתם; גם הקובץ בשם המקורי עודכן לאותו תוכן. אין צורך לדרוס שינויים מקומיים ב־Git כדי להשתמש בקובץ החדש.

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

**סדר מעודכן:** Ontop הוא כעת מחברת **09**, ו־Superset הוא מחברת **10**. לאחר עדכון המאגר פתחו את השמות החדשים; דוחות בדיקה היסטוריים שומרים את שמותיהם המקוריים.

| מחברת | נושא | תשתית |
|---|---|---|
| [01 — פורמטי קבצים](01_file_formats_HE.ipynb) | CSV, JSON, JSONL, Avro, Parquet ו־ORC; סכמה, קידוד, דחיסה וקריאה סלקטיבית | Python מקומי |
| [02 — Kafka, Flink ו־Iceberg מקומיים](02_local_kafka_flink_iceberg_HE.ipynb) | שתי אצוות, טרנספורמציה רציפה, checkpoints ו־snapshots | Docker; [קובצי הסביבה](local_stack/README_HE.md) |
| [03 — Confluent Cloud, גרסה מתוקנת](03_confluent_kafka_flink_iceberg_v2_HE.ipynb) | Kafka, Flink, Schema Registry ו־Tableflow לטבלת Iceberg | חשבון ושירותי Confluent Cloud; [התחלה מהירה](NOTEBOOK03_QUICKSTART_HE.md) |
| [04 — Iceberg מתקדם](04_advanced_iceberg_HE.ipynb) | Partitioning ו־evolution, שינוי סכמה, time travel, upsert/delete ותחזוקת קבצים | Python מקומי; עצמאית ממחברות 2–3 |
| [05 — Polaris וקטלוג משותף](05_polaris_multi_engine_HE.ipynb) | Kafka → Flink → Iceberg; קריאה ב־Flink וב־Doris, snapshots והרשאות קטלוג | Docker מבודד; [מדריך ההפעלה](POLARIS_QUICKSTART_HE.md) |
| [05ב — Doris ו־Polaris: התחלה מחדש](05b_polaris_doris_fresh_start_HE.ipynb) | תרגיל מחברת 5 עם אתחול סביבת המעבדה, בחירת פורטים פנויים ומפת כתובות בפועל | Docker; [הוראות התחלה מחדש](POLARIS_RESTART_QUICKSTART_HE.md) |
| [05ג — Doris MCP ו־OpenAI SDK](05c_doris_mcp_openai_HE.ipynb) | שרת MCP רשמי, גילוי סכמת טבלה, SQL וצ׳אט Gradio בעברית עם OpenAI SDK ו־`.env` | Docker ו־`.venv-doris-mcp`; [מדריך הפעלה](DORIS_MCP_QUICKSTART_HE.md) |
| [06 — Cube ושפה עסקית משותפת](06_cube_doris_semantic_layer_HE.ipynb) | Gradio ו־OpenAI → MCP → Cube → Doris; צ׳אט בעברית, קטלוג מדדים, SQL ובדיקת רעננות | בסיס Polaris ופרויקט Cube נפרד; [מדריך ההפעלה](CUBE_DORIS_QUICKSTART_HE.md) |
| [07 — מגשי נתונים בנקאיים](07_cube_bank_data_products_HE.ipynb) | שני לקוחות בשני סניפים; שירות עם לקוח ונציג; קטלוג, MCP וצ׳אט ללא סינון עסקי לפי משתמש | שני פרויקטי Docker ייחודיים לריצה, נתוני Iceberg סינתטיים ו־Cube; [מדריך](BANK_DATA_PRODUCTS_QUICKSTART_HE.md) |
| [08 — הרשאות מנהלי סניפים](08_cube_branch_permissions_HE.ipynb) | אותן שאלות תחת שני מנהלים; JWT מאומת, מדיניות Cube ובדיקת בקשה לסניף אחר; תרשים השוואת יתרות למפעיל המחברת באמצעות שתי זהויות נפרדות | עצמאית ממחברת 07; התחברות Gradio נפרדת לכל מנהל; [מדריך](BANK_DATA_PRODUCTS_QUICKSTART_HE.md) |
| [09 — Ontop וגרף ידע וירטואלי](09_ontop_doris_virtual_graph_HE.ipynb) | אונטולוגיה, RDF, מיפויים, SPARQL מעל Doris, הסקה ועדכון מקור; 10+3+1 בדיקות; צ׳אט Gradio אופציונלי בעברית | ברירת מחדל ללא שירותים; לחי Docker Linux amd64 ו־JDK 21 או 25; לצ׳אט תלויות נפרדות ו־OpenAI; [מדריך הפעלה](ONTOP_DORIS_QUICKSTART_HE.md) |
| [10 — Superset מעל Cube](10_superset_cube_dashboard_HE.ipynb) | דשבורד, מדדים סמנטיים ובדיקת נתוני התרשימים בשתי אצוות | Docker; [מדריך הפעלה](SUPERSET_CUBE_QUICKSTART_HE.md) |

## מה אומת במחברות 1–4

[דוחות הבדיקה המצורפים](validation/) מתעדים הרצה של **84 תאי קוד ב־Python 3.13.12**, באמצעות IPython בתוך תהליך, ללא שגיאות.

- במחברות 1 ו־4 הורצו בפועל כתיבה, קריאה ופעולות בטבלאות מקומיות, כולל בדיקות התוצאות.
- במחברות 2 ו־3 הורץ המסלול שאינו מפעיל שירותים. **האינטגרציה החיה עם Docker או Confluent Cloud לא הורצה בסביבת ההכנה**; ברירת המחדל משאירה אותה כבויה.
- Jupyter transport לא נבדק במארח ההכנה, בשל מגבלת sockets. פלטי המחברות נלכדו מהרצת קוד אמיתית דרך IPython.

למעבדה חיה, פעלו לפי ההכנות והדגלים המתוארים בכל מחברת וב־README_HE.md. קובץ `.env.confluent.example` מכיל placeholders בלבד; את המפתחות האישיים מזינים בקובץ המקומי המתואר במדריך.

התיקון במחברת 3 מחליף GET מקדים שחסם יצירת statement בבקשת POST ל־compute pool המוגדר, שומר מעקב בתוך ה־kernel אחרי בקשה שתוצאתה אינה ודאית, ומדווח איזה subject נכשל בבדיקת Schema Registry. הוא אינו משנה הרשאות בחשבון ואינו מהווה אימות להרצה חיה מקצה לקצה.

## אימות מחברת 5

המחברת מבחינה בין מסלול הכנה מקומי לבין בדיקה חיה. `RUN_LIVE_POLARIS=False` אינו בודק Docker, הרשאות או זרימת נתונים. במסלול החי מתקבלת הצלחה רק לאחר אימות תוצאות משני המנועים, מצב הטבלה ובדיקת ההרשאות. פרטי ההרצה והאבחון מופיעים ב־[מדריך Polaris](POLARIS_QUICKSTART_HE.md).

## אימות מחברת 6

מחברת 06 מתחילה כברירת מחדל בהרצה חיה, מאתחלת את שני פרויקטי המעבדה תוך שמירת volumes ובוחרת פורטים פנויים. `RUN_LIVE_CUBE=False` מציג תכנון וחישובים מקומיים בלבד. סעיף 14 מוסיף כלי MCP אמיתיים, צ׳אט Gradio עם מפתח מ־`.env` וקטלוג מדדים שאינו דורש LLM; השירותים נשארים פעילים עד ניקוי ידני. [מדריך MCP ושאלות בעברית](CUBE_MCP_QUICKSTART_HE.md). במסלול החי המחברת בודקת את חיבור MySQL driver של Cube אל Doris בשלוש שאילתות: מדדים כוללים, פילוח לפי עדיפות וסינון לעדיפות גבוהה. כל תוצאה מושווית ל־Python ול־SQL ישיר; אחרי אצווה שנייה נדרש snapshot חדש ואותו מופע Cube, עם קריאה רעננה מפורשת. מונחי המודל בעברית נקראים מ־`/meta`. זוהי בדיקת התאימות של השאילתות המוגדרות במעבדה, ולא טענה למחבר Doris רשמי של Cube. [הוראות והיקף האימות](CUBE_DORIS_QUICKSTART_HE.md).

## אימות מחברת 09 — Ontop

[המסלול הבסיסי עבר הרצה מלאה ב־Jupyter ב־17.12.2026](https://github.com/paulavrahami/kafka-python-lesson/actions/runs/49986935886), לפני הוספת הרחבת הצ׳אט: מצב לימוד ב־Windows וב־Linux, והרצה חיה מול Docker/Linux. בהרצה החיה עברו 10 השוואות SPARQL/SQL, 3 בקרות אונטולוגיה ושינוי מקור אחד, כולל ניקוי ממוקד. [סיכום הראיות ההיסטורי — לפני שינוי המספר מ־10 ל־09](validation/10_ontop_doris_virtual_graph_HE.json). הרצת Docker חיה ב־Windows לא נבדקה ב־CI זה.

הרחבת השפה הטבעית מותקנת בנפרד באמצעות `ontop_bank_poc/chat_requirements.txt` ומופעלת רק עם `RUN_LIVE_ONTOP=True`, `ENABLE_NATURAL_LANGUAGE=True` ו־`LAUNCH_GRADIO=True`. המפתח נטען מקומית לפי סדר הקדימויות: משתני תהליך, `iceberg_workshop/.env`, ואז `.env` שבשורש המאגר; הפלט מציג רק מידע בטוח על ההגדרות. ללא מפתח אפשר לעיין בקטלוג שבממשק, אך אין קריאות למודל. הצגת SQL כבויה כברירת מחדל; מסמנים בממשק את אפשרות הצגת SQL כדי לבקש מ־Ontop תרגום אמיתי באמצעות קריאת reformulate נוספת. כשהממשק פעיל, מסיימים עם `CLEANUP_NOW=True` בתא הניקוי. בדיקות OpenAI מדומות ובדיקות Ontop חיות הן ראיות נפרדות; אין לייחס להן קריאה אמיתית למודל. זהו ניסוי localhost, והרשאות Cube ממחברת 08 אינן נאכפות במסלול Ontop.

## אימות מחברת 10 — החיבור של Superset

[הבדיקה החיה של Superset עברה ב־12 בדצמבר 2026](https://github.com/paulavrahami/kafka-python-lesson/actions/runs/48992297267): ארבעת התרשימים השמורים הושוו ל־Cube, ל־Doris ול־Python בשתי אצוות; התוצאה הסופית הייתה 5 אירועים ו־4 פניות ייחודיות. [דוח הראיות ההיסטורי — לפני שינוי המספר מ־09 ל־10](validation/09_superset_cube_dashboard_HE.json) מפרט את השאילתות, התוצאות והיקף הבדיקה.
