<div dir="rtl" style="text-align:right">
<h1>סביבת העבודה המקומית: Kafka, Flink, Iceberg</h1>
<p>המחברת 02 מפעילה את הסביבה, בודקת מוכנות, יוצרת topic ו־namespace ייחודיים,
ומאמתת שורות בטבלת Iceberg. בתחילה RUN_LIVE_LOCAL=False. לאחר התקנת
Docker Desktop עם Linux containers והפעלת ה־kernel המתאים, שנו אותו ל־True והריצו מההתחלה.</p>
<p>יש לשמור את התיקייה local_stack ליד המחברת. Python פועל במחשב המשתמש ומתקשר
עם SQL Gateway ב־HTTP; אין צורך להתקין PyFlink או Java במחשב המשתמש.</p>
<h2>הכנה</h2>
<ul>
<li>Docker Desktop פעיל, Linux containers, ורכיב Docker Compose v2.</li>
<li>הקצאת זיכרון סבירה: כ־8GB ל־Docker היא נקודת פתיחה למעבדה, ושטח פנוי להורדות ולבנייה.</li>
<li>גישה לרשת בזמן בנייה ראשונה: Docker Hub, Maven Central, שרת Go modules ומאגר MinIO.</li>
<li>פורטים מקומיים פנויים: 29092, 8081, 8083, 8181, 19000, 19001.</li>
</ul>
<p>MinIO נבנה מקוד המקור הרשמי בתג RELEASE.2025-10-15T17-29-55Z.
ההפצה הקהילתית עברה להפצת מקור, ולכן לא מסתמכים על תמונת minio/minio הישנה.
הבנייה הראשונה יכולה להימשך כמה דקות; בניות מאוחרות משתמשות במטמון Docker.</p>
<h2>פקודות ידניות, אם רוצים להפעיל מראש</h2>
<pre dir="ltr" style="text-align:left">docker compose -f local_stack/compose.yaml build
docker compose -f local_stack/compose.yaml up -d
docker compose -f local_stack/compose.yaml ps
docker compose -f local_stack/compose.yaml logs --tail 100
docker compose -f local_stack/compose.yaml stop</pre>
<p>הפקודה stop שומרת volumes. גם המחברת אינה מוחקת volumes, טבלאות או topics.
בכל הרצה חדשה נוצרים שמות ייחודיים. זו סביבת לימוד מקומית עם פרטי גישה ידועים
שמופיעים ב־compose; הפורטים ממופים למחשב המקומי בלבד.</p>
<h2>כתובות MinIO ומניעת התנגשות בפורט 9000</h2>
<p>הגישה מהמחשב משתמשת ב־<code>http://localhost:19000</code> עבור S3 וב־<code>http://localhost:19001</code> עבור מסוף MinIO. מיפויי Docker הם <code>127.0.0.1:19000:9000</code> ו־<code>127.0.0.1:19001:9001</code>. בתוך רשת Docker הכתובת נשארת <code>http://minio:9000</code>, ובדיקת הבריאות בתוך קונטיינר MinIO נשארת על פורט 9000.</p>
<p>לאחר עדכון מגרסה שפורסמה על פורט 9000, עצרו את שירותי הסדנה, עדכנו מ־Git והפעילו מחדש את המחברת מתחילתה. המחברת תפעיל Compose עם המיפוי החדש ותיצור מחדש את הקונטיינר שהגדרתו השתנתה. עצירה שומרת את ה־volumes.</p>
<p>אם בוחרים פורט מארח אחר, יש לעדכן גם את מיפוי ה־ports ב־Compose וגם את MINIO_URL במחברת. חיבור PyArrow להקמת ה־bucket נגזר כעת מ־MINIO_URL, כמו בדיקת המוכנות וחיבור PyIceberg.</p>
<h2>Kafka: חיבור Windows, מוכנות Topic ושגיאות מסירה</h2>
<p>Python מתחבר ל־<code>127.0.0.1:29092</code>. גם AdminClient וגם Producer
משתמשים ב־<code>broker.address.family=v4</code>, בהתאם למיפוי הפורט ב־Docker.
הגדרה זו חלה גם על הכתובת <code>localhost:29092</code> ש־Kafka מחזיר במטא־נתונים.
משימת Flink ממשיכה להשתמש בכתובת הפנימית <code>kafka:9092</code>.</p>
<p>המצב healthy של Kafka ב־Compose נבדק דרך החיבור הפנימי בקונטיינר. במחברת
נבדקים גם מטא־נתונים מהמחשב, ולאחר יצירת Topic נבדקת מחיצה 0 עם Leader מוכר
שנמצא ב־ISR. לפני כל אצווה חוזרת הבדיקה דרך אותו Producer שישלח את ההודעות.
בדיקת המוכנות אינה מבצעת כתיבה ואינה מוכיחה שהמשלוח עצמו יצליח.</p>
<p>לכל הודעה יש חלון מסירה של 30 שניות; flush מוגבל ל־35 שניות. הצלחה מחייבת
אישור מסירה לכל הודעה, אפס שגיאות מסירה ותור ריק. שגיאות חיבור כלליות עשויות
להיות זמניות; הן נרשמות לצורך אבחון, ואינן מבטלות אישורי מסירה שהתקבלו.</p>
<p>בכל ניסיון משלוח נשמר דוח <code>kafka_batch_1.json</code> או
<code>kafka_batch_2.json</code> בתיקיית <code>outputs/notebook02_&lt;RUN_ID&gt;</code>.
הדוח כולל גרסאות client, כתובות brokers, Leader ו־ISR, מספר ההודעות שנכנסו לתור,
אישורי מסירה, שגיאות מסירה ושגיאות חיבור. כשל מוכנות נשמר גם בקובץ
<code>kafka_topic_not_ready.json</code>. הנתיב המלא מוצג בפלט התא.</p>
<p><b>במקרה של _MSG_TIMED_OUT:</b> remaining=0 אינו מעיד על הצלחה; ייתכן שכל
ההודעות יצאו מהתור עם שגיאה. ייתכן גם שהודעה נשמרה אך האישור לא התקבל בזמן.
אין לאפס SENT_BATCHES ואין לשלוח שוב את אותה אצווה בהרצה הזאת. השאירו את ה־kernel
פתוח, שמרו את הפלט והריצו את תא הניקוי לפני התחלת ריצה חדשה.</p>
<h3>עדכון מ־Git אחרי כשל משלוח</h3>
<ol>
<li>במחברת הישנה, לפני איפוס kernel, הציגו ושמרו את RUN_ID, TOPIC ו־LOCAL_JOB_ID.
בתא זמני הגדירו <code>STOP_STACK_AT_END=False</code>, ואז הריצו את תא הקוד של
״שלב 17 — ביטול המשימה ועצירת השירותים״. ודאו שהמשימה במצב CANCELED ושה־session
נסגר, ללא שגיאת cleanup. אם הניקוי נכשל, השאירו את ה־kernel פתוח לאבחון.</li>
<li>שמרו את המחברת, כבו את ה־kernel וסגרו את לשונית המחברת. כך שמירה אוטומטית
של הקובץ הישן לא תחליף את הקוד המעודכן.</li>
<li>מתוך תיקיית iceberg_workshop ב־PowerShell הריצו את הפקודות הבאות. אם פקודה
נכשלת, עצרו ובדקו את הפלט לפני המשך העדכון.</li>
</ol>
<pre dir="ltr" style="text-align:left">docker compose -f local_stack/compose.yaml stop
git stash push -m "before-iceberg-kafka-fix" -- 02_local_kafka_flink_iceberg_HE.ipynb
git pull --ff-only</pre>
<p>ה־stash שומר את שינויי המחברת הישנה; אין להחיל אותו מיד על המחברת המעודכנת.
outputs ו־volumes נשמרים. אין צורך ב־down -v או במחיקת נתונים.</p>
<ol start="4">
<li>פתחו את המחברת המעודכנת ב־kernel חדש. הגדירו RUN_LIVE_LOCAL=True,
START_STACK_AUTOMATICALLY=True ו־STOP_STACK_AT_END=True, והריצו מההתחלה.
לריצה זו ייווצרו RUN_ID, Topic ו־namespace חדשים.</li>
</ol>
<h3>בדיקות קוד ללא Docker</h3>
<p>מתוך תיקיית iceberg_workshop אפשר להריץ
<code>python -m unittest discover -s tests -p test_kafka_delivery.py -v</code>.
הבדיקות משתמשות בלקוחות מדומים כדי לבדוק מוכנות, כשל מסירה, כשל באמצע הכנסת
אצווה לתור ומניעת משלוח חוזר. הן אינן בדיקת רשת או אינטגרציה עם Kafka.</p>
<h2>רכיבים מקובעים</h2>
<table>
<tr><th>רכיב</th><th>גרסה</th></tr>
<tr><td>Flink</td><td>1.20.3, Scala 2.12, Java 17</td></tr>
<tr><td>Kafka SQL connector</td><td>3.4.0-1.20</td></tr>
<tr><td>Iceberg runtime + AWS bundle</td><td>1.9.2</td></tr>
<tr><td>Hadoop client API + runtime</td><td>3.4.1</td></tr>
<tr><td>Kafka broker</td><td>3.9.1</td></tr>
<tr><td>Iceberg REST fixture</td><td>1.9.2, SQLite persisted on a volume</td></tr>
<tr><td>MinIO source</td><td>RELEASE.2025-10-15T17-29-55Z</td></tr>
</table>
<p>הגרסאות הן בחירה מקובעת למעבדה; אין כאן טענה שאלו הגרסאות האחרונות.</p>
<h2>סטטוס האימות</h2>
<p>נתוני הדוגמה, תקינות Python, מבנה המחברת והמסלול שאינו מפעיל שירותים נבדקים
בנפרד. סביבת הכתיבה לא סיפקה Docker, ולכן אין לייחס לחבילה הרצת Docker מוצלחת.
המחברת מסמנת הצלחה חיה רק אחרי מצב RUNNING, checkpoint שהושלם, snapshot
ושורות זהות לתוצאה הצפויה. כשל בבנייה, בחיבור או בקריאה מעלה שגיאה.</p>
<h2>מקורות</h2>
<ul>
<li><a href="https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html">librdkafka: חיבור IPv4 והגבלות זמן</a></li>
<li><a href="https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md">librdkafka: שגיאות מסירה ו־timeout</a></li>
<li><a href="https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html">Confluent Python: metadata, callbacks ו־flush</a></li>
<li><a href="https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/resource-providers/standalone/docker/">Flink Docker</a></li>
<li><a href="https://flink.apache.org/downloads/">התאמת Kafka connector 3.4.0 ל־Flink 1.20</a></li>
<li><a href="https://iceberg.apache.org/docs/latest/flink-ddl/">Iceberg Flink catalog ו־DDL</a></li>
<li><a href="https://github.com/apache/iceberg/blob/apache-iceberg-1.9.2/gradle/libs.versions.toml">גרסאות תלויות Iceberg 1.9.2</a></li>
<li><a href="https://github.com/apache/iceberg/blob/apache-iceberg-1.9.2/docker/iceberg-rest-fixture/Dockerfile">תמונת REST fixture הרשמית</a></li>
<li><a href="https://github.com/minio/minio/releases/tag/RELEASE.2025-10-15T17-29-55Z">תג המקור של MinIO</a></li>
</ul>
</div>
