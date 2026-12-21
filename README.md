<div dir="rtl" lang="he" align="right">
<h1 dir="rtl" align="right">Kafka עם Python — יסודות, Streaming מקומי וענן</h1>
<p dir="rtl" align="right">מעבדה לסטודנטים בעברית, בסביבת <strong>Cursor + uv + Python 3.13.12</strong>. מתחילים בעשרה אירועים מוכרים כדי להבין Kafka, ואז מפעילים זרם אמיתי מ־Wikimedia ושומרים אותו ב־OpenSearch עד עצירה יזומה — עם Kafka מקומי או ב־Confluent Cloud.</p>
<table dir="rtl" width="100%">
<thead><tr>
<th dir="rtl" align="right">סדר הלימוד</th>
<th dir="rtl" align="right">מה עושים?</th>
<th dir="rtl" align="right">איך מסתיימת ההרצה?</th>
</tr></thead><tbody>
<tr><td dir="rtl" align="right"><a href="01_Kafka_Synthetic_HE.ipynb"><strong>1. עשרה אירועים סינתטיים</strong></a></td><td dir="rtl" align="right">שולחים עשרה אירועים ל־Kafka מקומי, קוראים אותם, מדגימים Replay ומחשבים ספירות וחלונות.</td><td dir="rtl" align="right">הרצה סופית. אפשר להפעיל Run All.</td></tr>
<tr><td dir="rtl" align="right"><a href="02_Wikimedia_Streaming_OpenSearch_HE.ipynb"><strong>2. Wikimedia Streaming אל OpenSearch</strong></a></td><td dir="rtl" align="right">קולטים אירועים ברצף; Producer שולח ל־Kafka ו־Consumer כותב למסמכי OpenSearch.</td><td dir="rtl" align="right">אין מגבלת כמות או זמן כוללת. עוצרים את תא הזרם ידנית.</td></tr>
<tr><td dir="rtl" align="right"><a href="03_Wikimedia_Confluent_Cloud_HE.ipynb"><strong>3. Streaming דרך Confluent Cloud</strong></a></td><td dir="rtl" align="right">אותו מקור Wikimedia ואותו יעד OpenSearch, עם Kafka מנוהל בענן וחיבור SASL/TLS.</td><td dir="rtl" align="right">ללא מגבלת כמות או זמן כוללת; עוצרים ידנית. נדרשים חשבון ענן ו־Kafka API Key.</td></tr>
</tbody></table>
<p dir="rtl" align="right"><strong>להסבר צעד אחר צעד:</strong> <a href="docs/NOTEBOOK_WALKTHROUGH_HE.md">המדריך המפורט לשתי המחברות</a>. הוא כולל שני תרשימים, מושגים, תוצאות צפויות ופירוש המונים.</p>
<p dir="rtl" align="right"><strong>להתחלה במחשב:</strong> פתחו מקומית בדפדפן את <a href="START_HERE_HE.html">START_HERE_HE.html</a>. להתקנה מלאה ולפתרון תקלות פתחו את <a href="Kafka_Installation_Guide_HE.html">Kafka_Installation_Guide_HE.html</a>. GitHub עשוי להציג את קוד ה־HTML; את הגרסה המעוצבת פותחים מתוך תיקיית הפרויקט שהורדתם.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">מה מתקינים?</h2>
<table dir="rtl" width="100%">
<thead><tr>
<th dir="rtl" align="right">רכיב</th>
<th dir="rtl" align="right">תפקיד</th>
</tr></thead><tbody>
<tr><td dir="rtl" align="right"><a href="https://git-scm.com/downloads">Git</a></td><td dir="rtl" align="right">הורדה ועדכון של הפרויקט.</td></tr>
<tr><td dir="rtl" align="right"><a href="https://cursor.com/downloads">Cursor</a></td><td dir="rtl" align="right">עריכת קוד והרצת מחברות; התקינו בעורך את הרחבות Python ו־Jupyter.</td></tr>
<tr><td dir="rtl" align="right"><a href="https://docs.astral.sh/uv/getting-started/installation/">uv</a></td><td dir="rtl" align="right">התקנת Python 3.13.12 וניהול חבילות לפי uv.lock.</td></tr>
<tr><td dir="rtl" align="right"><a href="https://docs.docker.com/desktop/setup/install/windows-install/">Docker Desktop</a></td><td dir="rtl" align="right">הפעלת Kafka ו־OpenSearch במכולות Linux מקומיות.</td></tr>
</tbody></table>
<p dir="rtl" align="right">המסלול מניח ש־Cursor וה־Kernel רצים מקומית באותו מחשב שבו פועל Docker Desktop. במחברות 01 ו־02 אין צורך בחשבון Confluent או בשירות ענן. מחברת 03 משתמשת בחשבון Confluent Cloud לפי הוראות הענן בהמשך.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">1. מורידים ומכינים את סביבת Python</h2>
<p dir="rtl" align="right">במסוף PowerShell:</p>
</div>

```powershell
git clone https://github.com/paulavrahami/kafka-python-lesson.git
cd kafka-python-lesson
uv python install 3.13.12
uv sync --locked
```

<div dir="rtl" lang="he" align="right">
<p dir="rtl" align="right">ב־Cursor בחרו <strong>File → Open Folder</strong> ופתחו את כל תיקיית הפרויקט. במסוף המשולב מריצים את פקודות המדריך; אין להדביק פקודות PowerShell בתא Python.</p>
<p dir="rtl" align="right">בחרו במחברת <strong>Select Kernel → Python Environments → .venv</strong>. ב־Windows הנתיב הוא <code dir="ltr">.venv\Scripts\python.exe</code>. התא הראשון מדפיס את הגרסה ואת הנתיב. החבילות, כולל ipykernel, confluent-kafka, requests ו־opensearch-py, מנוהלות באמצעות uv.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">2. מפעילים Kafka ומריצים את פרויקט 1</h2>
<p dir="rtl" align="right">פתחו Docker Desktop מתפריט Start והמתינו להפעלת המנוע. במסוף הפרויקט:</p>
</div>

```powershell
uv run --locked python scripts/kafka_docker.py start
uv run --locked python scripts/check_kafka.py
```

<div dir="rtl" lang="he" align="right">
<p dir="rtl" align="right">הסקריפט מוריד, לפי הצורך, את <code dir="ltr">apache/kafka:4.4.0</code> ומפעיל מכולה בשם <code dir="ltr">kafka-python-lab</code>. בדיקת החיבור הנפרדת פונה לשרת בכתובת <code dir="ltr">127.0.0.1:9092</code> ובודקת גם את הכתובות שהוא מפרסם.</p>
<p dir="rtl" align="right">פתחו את <a href="01_Kafka_Synthetic_HE.ipynb">מחברת 01</a>, השאירו <code dir="ltr">USE_KAFKA = True</code> והפעילו <strong>Restart Kernel and Run All</strong>. בכל הרצה מלאה נוצר Topic חדש. התוצאות הצפויות: עשרה אירועים, שישה בוטים וארבעה שאינם בוטים; חלונות עשר השניות שאינם ריקים מכילים <code dir="ltr">[3, 2, 2, 1, 2]</code> אירועים.</p>
<p dir="rtl" align="right">לתרגול מקומי בלי שרת, אפשר לבחור במפורש <code dir="ltr">USE_KAFKA = False</code>. אז הפלט מסומן OFFLINE ואין שליחה, צריכה או Commit מול Kafka.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">3. מוסיפים OpenSearch ומריצים את פרויקט 2</h2>
<p dir="rtl" align="right">לפני ההפעלה הראשונה הכינו לפחות 4 GB זיכרון זמינים ל־Docker, בהתאם ל־<a href="https://docs.opensearch.org/latest/install-and-configure/install-opensearch/docker/">תיעוד OpenSearch</a>. Kafka ו־Cursor צריכים זיכרון נוסף. ב־WSL 2 ניהול הזיכרון נעשה בהגדרות WSL; פירוט ופקודות <code dir="ltr">vm.max_map_count=262144</code> נמצאים במדריך ההתקנה.</p>
</div>

```powershell
uv run --locked python scripts/opensearch_docker.py start
```

<div dir="rtl" lang="he" align="right">
<p dir="rtl" align="right">המכולה משתמשת ב־<code dir="ltr">opensearchproject/opensearch:3.10.0</code> ובכתובת <code dir="ltr">http://127.0.0.1:9200</code>. נתוני OpenSearch נשמרים ב־volume בשם <code dir="ltr">opensearch-python-lab-data</code>. זוהי תצורת מעבדה מקומית ללא אימות, הקשורה ל־localhost.</p>
<p dir="rtl" align="right">פתחו את <a href="02_Wikimedia_Streaming_OpenSearch_HE.ipynb">מחברת 02</a> והתקדמו לפי הסדר. תא בדיקת החיבורים מכין Topic ו־Index חסרים. ההגדרות הבאות כבר קיימות במחברת:</p>
</div>

```python
TOPIC = "python.wikimedia.continuous.v1"
GROUP_ID = "python-wikimedia-opensearch-v1"
INDEX = "wikimedia-recentchanges-v1"
MAX_EVENTS = None
MAX_SECONDS = None
```

<div dir="rtl" lang="he" align="right">
<p dir="rtl" align="right"><strong>תא הזרם נשאר פעיל בכוונה.</strong> עוצרים באמצעות כפתור העצירה של התא; בתהליך מסוף משתמשים ב־Ctrl+C. אם בחרתם Run All, בטלו את ההמשך לאחר העצירה והריצו את תאי החיפוש והסיכום ידנית. אין צורך לאתחל את ה־Kernel כדי לעצור.</p>
<p dir="rtl" align="right">השמות הקבועים מאפשרים המשך מהמיקום ששמרה קבוצת הצרכנים. כתיבה ל־OpenSearch מאושרת לפני Commit. מזהה מסמך קבוע מאפשר לעבד שוב את אותו אירוע בלי ליצור עבורו מסמך נוסף; אין כאן עסקה אטומית או הבטחת Exactly Once בין שני השרתים.</p>
<p dir="rtl" align="right">המונים עשויים לכלול backlog מהרצות קודמות: מספר הכתיבות אינו בהכרח מספר האירועים שקלט השולח הנוכחי או מספר המסמכים הייחודיים. התורים ומטמון המזהים מוגבלים בזיכרון, אך נתוני Kafka ו־OpenSearch יכולים לגדול בדיסק.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">4. מריצים את גרסת הענן — מחברת 03</h2>
<p dir="rtl" align="right"><a href="03_Wikimedia_Confluent_Cloud_HE.ipynb">מחברת 03</a> מריצה את תהליך מחברת 02 מול <strong>Confluent Cloud</strong>. Kafka פועל בענן; קוד Python רץ ב־Cursor; OpenSearch נשאר מקומי כברירת מחדל. במסלול הזה אין צורך להפעיל Kafka ב־Docker.</p>
<p dir="rtl" align="right">תחילה הכינו ב־Confluent Cloud אשכול נגיש, Topic בשם <code dir="ltr">python.wikimedia.cloud.v1</code> עם שלוש מחיצות, הרשאות מתאימות ו־Kafka API Key. את ההוראות המדויקות תמצאו ב־<a href="docs/CONFLUENT_CLOUD_HE.md">מדריך החיבור לענן</a>.</p>
<p dir="rtl" align="right">העתיקו פעם אחת את <code dir="ltr">confluent-cloud.properties.example</code> לקובץ <code dir="ltr">confluent-cloud.properties</code>, והכניסו לעותק המקומי את הכתובת, המפתח והסוד. הקובץ האמיתי מוחרג מ־Git. אין להכניס סודות לתאי המחברת או להדפיס את מילון החיבור.</p>
<p dir="rtl" align="right">פתחו את מחברת 03 ובחרו את ה־Kernel של <code dir="ltr">.venv</code>. ההכנה בודקת Topic קיים בלבד; אישורי המסירה וה־Commit נבדקים במהלך הזרימה. עצירת המחברת אינה מוחקת משאבים בענן או מפסיקה בהכרח את חיובם.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">פקודות שימושיות</h2>
<p dir="rtl" align="right">מצב ולוגים:</p>
</div>

```powershell
uv run --locked python scripts/kafka_docker.py status
uv run --locked python scripts/kafka_docker.py logs
uv run --locked python scripts/opensearch_docker.py status
uv run --locked python scripts/opensearch_docker.py logs
```

<div dir="rtl" lang="he" align="right">
<p dir="rtl" align="right">בסיום, עצרו תחילה את תא הזרם ואז את השירותים:</p>
</div>

```powershell
uv run --locked python scripts/opensearch_docker.py stop
uv run --locked python scripts/kafka_docker.py stop
```

<div dir="rtl" lang="he" align="right">
<p dir="rtl" align="right">פקודות stop משאירות את המכולות במקומן. volume הנתונים של OpenSearch נשמר. הפעלה חוזרת באמצעות start משתמשת במשאבים הקיימים. אל תמחקו מכולות או נתונים כדי לפתור תקלה בלי לבדוק אותם.</p>
<p dir="rtl" align="right">לאבחון Kafka ראו את <a href="docs/KAFKA_TROUBLESHOOTING_HE.md">מדריך התקלות</a>; בשתי המחברות החדשות שם ה־Topic הנוכחי מופיע במשתנה <code dir="ltr">TOPIC</code>.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">מפת הפרויקט ובדיקות</h2>
<table dir="rtl" width="100%">
<thead><tr>
<th dir="rtl" align="right">קובץ</th>
<th dir="rtl" align="right">תפקיד</th>
</tr></thead><tbody>
<tr><td dir="rtl" align="right"><a href="scripts/lesson_basics.py"><code dir="ltr">scripts/lesson_basics.py</code></a></td><td dir="rtl" align="right">עשרת האירועים הקבועים, עזרי Kafka וחישובי פרויקט 1.</td></tr>
<tr><td dir="rtl" align="right"><a href="scripts/wikimedia_stream.py"><code dir="ltr">scripts/wikimedia_stream.py</code></a></td><td dir="rtl" align="right">קליטה הדרגתית, אימות אירועים, חידוש חיבור ומטמון מזהים מוגבל.</td></tr>
<tr><td dir="rtl" align="right"><a href="scripts/kafka_opensearch_streaming.py"><code dir="ltr">scripts/kafka_opensearch_streaming.py</code></a></td><td dir="rtl" align="right">השולח, הצרכן והכתיבה ל־OpenSearch בפרויקט 2.</td></tr>
<tr><td dir="rtl" align="right"><a href="tests"><code dir="ltr">tests/</code></a></td><td dir="rtl" align="right">בדיקות אוטומטיות להתנהגות, להתאוששות, לקליטה ולהכנת השירותים.</td></tr>
</tbody></table>
<p dir="rtl" align="right">כלולות בדיקות אוטומטיות, כולל תרחישי כשל ושירותים מדומים. חיבור מלא של Docker, Kafka ו־OpenSearch תלוי בסביבת המחשב ונבדק באמצעות תאי ההכנה והרצתכם; אין להסיק ממעבר בדיקות מדומות ששרתים חיים נבדקו.</p>
<p dir="rtl" align="right">המחברת <a href="Kafka_Python_Step_by_Step_HE.ipynb"><code dir="ltr">Kafka_Python_Step_by_Step_HE.ipynb</code></a> נשמרת <strong>לעיון בגרסה המשולבת הקודמת בלבד</strong>. מסלול הלימוד הוא מחברת 01 ליסודות, ומחברת 02 לזרימה מקומית או מחברת 03 לזרימה דרך Kafka בענן.</p>
<p dir="rtl" align="right">המעבדה נכתבה בפייתון בהשראת <a href="https://github.com/conduktor/kafka-beginners-course">קורס Kafka למתחילים של Conduktor</a>. מקורות רשמיים והסבר מפורט נמצאים במדריך שתי המחברות.</p>
</div>


<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">המשך הקורס — Apache Flink</h2>
<p dir="rtl" align="right">ב־<a href="flink_workshop/README.md"><strong>סדנת Flink בעברית</strong></a> ממשיכים מ־Kafka לעיבוד זרמים: זמן אירוע, Watermarks, חלונות וספירת עריכות לפי אתר ויקי. הסדנה כוללת שתי מחברות שמריצים ידנית, תא אחר תא, על אותם נתוני הוראה.</p>
<ul dir="rtl">
<li><a href="flink_workshop/01_Flink_Docker_HE.ipynb">מחברת Flink מקומית עם Docker</a></li>
<li><a href="flink_workshop/02_Flink_Confluent_Cloud_HE.ipynb">מחברת Flink עם Confluent Cloud</a></li>
<li><a href="flink_workshop/slides/Apache_Flink_Lecture_HE.pptx">מצגת PowerPoint</a> | <a href="flink_workshop/slides/Apache_Flink_Lecture_HE.pdf">מצגת PDF</a></li>
</ul>
<p dir="rtl" align="right">פתחו את התיקייה <code dir="ltr">flink_workshop</code> כפרויקט נפרד ב־Cursor והפעילו את תוכנית האתחול לפי המדריך. לסדנה סביבת UV משלה; את הגדרות הענן משלימים בקובץ מקומי שאינו עולה ל־GitHub.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">המשך הקורס — Apache Iceberg ופורמטי קבצים</h2>
<p dir="rtl" align="right">ב־<a href="iceberg_workshop/README.md"><strong>סדנת Iceberg בעברית</strong></a> ממשיכים מפורמטי הקבצים לעבודה עם טבלאות, Kafka ו־Flink. הסדנה כוללת עשר מחברות עיקריות וגרסאות נוספות, עם הסברים, קוד ותרגילים: Polaris וקטלוג משותף ל־Flink ול־Doris, שכבה סמנטית עם Cube, מגשי נתונים בנקאיים, הרשאות מנהלי סניפים, גרף ידע וירטואלי עם Ontop ודשבורד Superset.</p>
<ul dir="rtl">
<li><a href="iceberg_workshop/01_file_formats_HE.ipynb">1. פורמטי קבצים: CSV, JSON, JSONL, Avro, Parquet ו־ORC</a></li>
<li><a href="iceberg_workshop/02_local_kafka_flink_iceberg_HE.ipynb">2. Kafka ו־Flink אל Iceberg בסביבת Docker מקומית</a></li>
<li><a href="iceberg_workshop/03_confluent_kafka_flink_iceberg_HE.ipynb">3. Kafka ו־Flink ב־Confluent Cloud, עם Tableflow ו־Iceberg</a></li>
<li><a href="iceberg_workshop/04_advanced_iceberg_HE.ipynb">4. פעולות מתקדמות: Partitioning, שינוי חלוקה וסכמה, Time Travel ותחזוקה</a></li>
<li><a href="iceberg_workshop/05_polaris_multi_engine_HE.ipynb">5. Polaris וקטלוג משותף ל־Flink ול־Doris</a></li>
<li><a href="iceberg_workshop/06_cube_doris_semantic_layer_HE.ipynb">6. Cube מעל Doris — מדדים ומונחים ארגוניים בעברית</a></li>
<li><a href="iceberg_workshop/07_cube_bank_data_products_HE.ipynb">7. מגשי נתונים בנקאיים — לקוחות, פיקדונות, הלוואות ושירות</a></li>
<li><a href="iceberg_workshop/08_cube_branch_permissions_HE.ipynb">8. הרשאות מנהלי סניפים — זהות מאומתת וסינון שורות ב־Cube</a></li>
<li><a href="iceberg_workshop/09_ontop_doris_virtual_graph_HE.ipynb">9. Ontop — אונטולוגיה, גרף וירטואלי ושאלות בעברית מעל Doris</a></li>
<li><a href="iceberg_workshop/10_superset_cube_dashboard_HE.ipynb">10. Superset מעל Cube — דשבורד ובדיקת מדדים מקצה לקצה</a></li>
</ul>
<p dir="rtl" align="right">פתחו את <code dir="ltr">iceberg_workshop</code> כפרויקט ב־Cursor והכינו בתוכה סביבת Python 3.13.12 לפי <a href="iceberg_workshop/README_HE.md">המדריך המלא</a>. מחברות 1 ו־4 פועלות מקומית; הפעלת המסלולים החיים במחברות 2 ו־3 דורשת Docker או חשבון Confluent בהתאם להנחיות. בחבילה נבדקו הפעולות המקומיות; הרצת Docker מקצה לקצה והרצת Confluent Cloud לא בוצעו בעת הכנת סדנת Iceberg.</p>
</div>


<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">חדש — Polaris ושני מנועי שאילתות</h2>
<p dir="rtl" align="right"><a href="iceberg_workshop/05_polaris_multi_engine_HE.ipynb"><strong>מחברת 5: Polaris, Flink ו־Doris</strong></a> ממשיכה את Kafka ו־Iceberg בסביבת Docker נפרדת. משימת Flink כותבת אירועים מ־Kafka, ושני המנועים קוראים את אותה טבלת Iceberg דרך Polaris. התרגיל כולל snapshots ובדיקת הרשאות קטלוג.</p>
<p dir="rtl" align="right">התחילו ב־<a href="iceberg_workshop/POLARIS_QUICKSTART_HE.md">מדריך ההרצה ב־Windows, UV ו־Cursor</a>. אין צורך בחשבון ענן; מצב ברירת המחדל במחברת אינו מפעיל שירותים.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">חדש — Cube מעל Doris: שפה עסקית אחידה</h2>
<p dir="rtl" align="right"><a href="iceberg_workshop/06_cube_doris_semantic_layer_HE.ipynb"><strong>מחברת 6: Cube, Doris ו־Polaris</strong></a> מוסיפה מודל מדדים עם שמות ותיאורים בעברית. התרגיל משווה תוצאות Cube ל־SQL ישיר ול־Python, מציג SQL שנוצר ובודק רעננות אחרי שתי אצוות Kafka. Cube מתחבר ב־MySQL driver בפרויקט Docker נפרד, מעל בסיס Polaris הקיים.</p>
<p dir="rtl" align="right">פתחו את <a href="iceberg_workshop/CUBE_DORIS_QUICKSTART_HE.md">מדריך ההפעלה</a>. אפשר להשתמש ב־Python 3.12 ומעלה ובסביבה ממחברת 5; אין צורך להריץ קודם את מחברת 5 או בחשבון ענן. ההפעלה החיה דורשת שינוי מפורש של הדגל במחברת.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">מגשי נתונים בנקאיים והרשאות מנהלים</h2>
<p dir="rtl" align="right"><a href="iceberg_workshop/07_cube_bank_data_products_HE.ipynb"><strong>מחברת 7</strong></a> מציגה מגשי לקוחות, פיקדונות, הלוואות ושירות מעל Cube, עם קטלוג ו־MCP. <a href="iceberg_workshop/08_cube_branch_permissions_HE.ipynb"><strong>מחברת 8</strong></a> מוסיפה התחברות של מנהלי סניפים ומדיניות גישה, כך שכל מנהל מקבל רק את נתוני הסניף שלו. המחברות עצמאיות; הוראות ההרצה נמצאות ב־<a href="iceberg_workshop/BANK_DATA_PRODUCTS_QUICKSTART_HE.md">מדריך מגשי הנתונים הבנקאיים</a>.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">מחברת 09 — Ontop ואונטולוגיה מעל Doris</h2>
<p dir="rtl" align="right"><a href="iceberg_workshop/09_ontop_doris_virtual_graph_HE.ipynb"><strong>מחברת 09: גרף ידע וירטואלי</strong></a> מציגה את נתוני הבנק כישויות וקשרים, מלמדת SPARQL והסקה, ומשווה את התוצאות ל־SQL מעל אותן טבלאות Iceberg. הרחבת Gradio אופציונלית מוסיפה שאלות בעברית. המסלול הבסיסי עצמאי מ־Cube ומ־OpenAI; ברירת המחדל אינה מפעילה שירותים. <a href="iceberg_workshop/ONTOP_DORIS_QUICKSTART_HE.md">התקנה והרצה, כולל Java 21 או 25</a>.</p>
</div>

<div dir="rtl" lang="he" align="right">
<h2 dir="rtl" align="right">חדש — Superset מעל המדדים של Cube</h2>
<p dir="rtl" align="right"><a href="iceberg_workshop/10_superset_cube_dashboard_HE.ipynb"><strong>מחברת 10: דשבורד Superset</strong></a> יוצרת חיבור ל־SQL API של Cube, Dataset, מדדים ותרשימים. נתוני התרשימים נבדקים מול Cube, Doris ו־Python בשתי אצוות, כולל ספירה ייחודית שאינה מתחברת בין קבוצות חופפות. הדשבורד נשאר פעיל לעיון עד להפעלת תא הניקוי.</p>
<p dir="rtl" align="right"><a href="iceberg_workshop/SUPERSET_CUBE_QUICKSTART_HE.md">מדריך ההפעלה ב־Windows, UV ו־Cursor</a>. אין צורך בחשבון ענן או בהרצה מוקדמת של מחברת 6.</p>
</div>
