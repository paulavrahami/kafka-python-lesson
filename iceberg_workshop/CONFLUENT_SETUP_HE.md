# הגדרת מחברת 3 ל־Confluent Cloud

המדריך מיועד ל־Windows, ל־Cursor ול־Python 3.13.12. המסלול הוא **Python → Kafka → Flink מנוהל → Kafka מעובד → Tableflow → Iceberg**. השתמשו במשאבים קיימים שמתאימים למסלול; מזהים, כתובות ומפתחות מועתקים מהחשבון שלכם. אין בחבילה פרטי חשבון או הוכחה לחיבור חי.

## 1. המשאבים שצריכים להיות בחשבון

- environment ובו אשכול Kafka עם **רשת ציבורית ב־AWS**. אשכול Basic מספיק למעבדה; `us-east-1` הוא אזור לדוגמה שתומך גם ב־Flink וגם ב־Tableflow. בדקו את האזור האמיתי לפני מילוי התצורה: [זמינות אזורים וסוגי אשכולות](https://docs.confluent.io/cloud/current/get-started/regions.html).
- Schema Registry פעיל באותו environment, עם endpoint ציבורי, ו־Flink compute pool באותו environment ובאותו cloud/region של Kafka. בחרו pool קיים מתאים, או הקימו pool ייעודי עם מגבלת Max CFUs שמתאימה לתקציב: [הגדרת compute pool](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/create-compute-pool.html).
- בשלב 12 במחברת תפעילו Tableflow עם **Confluent Managed Storage** על הטופיק המעובד. אין צורך ב־S3 bucket או במפתחות AWS משלכם. אשכול פרטי דורש BYOS ואינו המסלול הזה: [מגבלות Tableflow](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html).

הקמת משאבים והפעלת הזרימה יכולות ליצור חיוב. אם המשאבים חסרים, השלימו את ההקמה בקונסולה עם בעל ההרשאות המתאים; אשף התצורה המקומי אינו מקים אותם.

## 2. סביבת Python ב־Cursor

פתחו ב־Cursor את תיקיית הפרויקט, ובטרמינל PowerShell עברו לתיקיית `iceberg_workshop`. אם סביבת `.venv` כבר מכילה Python 3.13.12 ואת דרישות החבילה, השתמשו בה. להתקנה ראשונה:

```powershell
uv python install 3.13.12
uv venv --python 3.13.12 .venv
uv pip install --python .\.venv\Scripts\python.exe -r .\requirements.txt
.\.venv\Scripts\python.exe -m ipykernel install --user --name iceberg-labs-313 --display-name "Python 3.13.12 - Iceberg Labs"
```

במחברת `03_confluent_kafka_flink_iceberg_HE.ipynb`, בחרו **Select Kernel → Python 3.13.12 - Iceberg Labs**, או את `.venv\Scripts\python.exe`. אין צורך להפעיל `Activate.ps1`. [UV ו־Jupyter](https://docs.astral.sh/uv/guides/integration/jupyter/).

## 3. הרשאות ומפתחות

אפשר להשתמש ב־service account ייעודי אחד לארבעת המפתחות. חשבון ההרצה אינו צריך להיות מנהל ארגון. העניקו לו את ההרשאות הבאות; ה־prefix מתייחס לברירת המחדל `DEMO_TOPIC_PREFIX=ai_iceberg3`:

| משאב והיקף | תפקידים לחשבון ההרצה | שימוש במחברת |
|---|---|---|
| ה־Flink compute pool שנבחר | `FlinkDeveloper` | יצירת statements, הפעלה ועצירה |
| Kafka Topic עם prefix ‏`ai_iceberg3_`, באשכול שנבחר | `DeveloperManage`, `DeveloperRead`, `DeveloperWrite` | יצירת שני הטופיקים, קריאה וכתיבה |
| Schema Registry Subject עם prefix ‏`ai_iceberg3_`, ב־Registry שנבחר | `DeveloperRead`, `DeveloperWrite` | יצירת סכמות ב־DDL וקריאת סכמות המפתח והערך |
| Kafka `Transactional-Id` עם prefix ‏`_confluent-flink_`, באשכול שנבחר | **`DeveloperRead` וגם `DeveloperWrite`** | עסקאות Kafka של Flink |

הגדירו את דפוס המשאב כ־**Prefix**, ולא כמחרוזת הכוללת `*`. אם שיניתם את קידומת הטופיקים, עדכנו גם את הרשאות הטופיקים וה־subjects. ההרשאות שייכות ל־principal שמחזיק במפתח Flink, ולא ל־compute pool עצמו. מקור: [Flink RBAC](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/flink-rbac.html).

לקריאת Tableflow נדרשים `DeveloperRead` על הטופיק ועל שני ה־subjects שלו, יחד עם מפתח Tableflow; הטבלה לעיל מכסה זאת כשאותו חשבון מחזיק בכל המפתחות. את ההפעלה הידנית בשלב 12 יבצע בעל הרשאות ניהול קיימות בחשבון. `TableflowAdmin` מאפשר ניהול Tableflow בסביבה, אך אינו מעניק קריאת נתונים. מקור: [Tableflow RBAC](https://docs.confluent.io/cloud/current/topics/tableflow/operate/tableflow-rbac.html).

ב־[API keys](https://confluent.cloud/settings/api-keys) בחרו **Add API key → Service account** ואת החשבון המתאים. הכינו ארבעה זוגות:

| שדות באשף | Resource scope בקונסולה |
|---|---|
| `KAFKA_API_KEY`, `KAFKA_API_SECRET` | **Kafka cluster** — ה־environment והאשכול שנבחרו |
| `SCHEMA_REGISTRY_API_KEY`, `SCHEMA_REGISTRY_API_SECRET` | **Schema Registry** — ה־environment וה־Registry שנבחרו |
| `FLINK_API_KEY`, `FLINK_API_SECRET` | **Flink region** — ה־environment, ‏AWS והאזור שנבחרו |
| `TABLEFLOW_API_KEY`, `TABLEFLOW_API_SECRET` | **Tableflow** |

ליצירת מפתחות של service account נדרש למפעיל `OrganizationAdmin` או `ResourceOwner` על אותו service account. סוד מוצג רק בעת יצירתו; הזינו אותו בהמשך באשף המקומי. אל תשלחו מפתחות בצ׳אט. מפתח Global אינו תחליף במסלול Basic + Schema Registry ציבורי. מקורות: [יצירת מפתחות](https://docs.confluent.io/cloud/current/security/authenticate/workload-identities/service-accounts/api-keys/manage-api-keys.html), [מגבלות ה־scopes](https://docs.confluent.io/cloud/current/security/authenticate/workload-identities/service-accounts/api-keys/overview.html).

## 4. מאיפה מעתיקים כל ערך?

| שדה | מקום בקונסולה וערך להעתקה |
|---|---|
| `CONFLUENT_ORG_ID` | לחיצה על שם הארגון → **Details**, או [Organizations](https://confluent.cloud/settings/organizations) → המזהה של הארגון המסומן Current |
| `CONFLUENT_ENV_ID` | **Environments → הסביבה שנבחרה** → מזהה environment, שמתחיל ב־`env-` |
| `FLINK_CATALOG` | שם התצוגה המדויק של אותה סביבה; זהו שם SQL, ולא המזהה |
| `KAFKA_CLUSTER_ID` | פתיחת האשכול → **Overview / Cluster settings → Cluster ID**, שמתחיל ב־`lkc-` |
| `FLINK_DATABASE` | שם התצוגה המדויק של אותו אשכול Kafka; זהו שם SQL, ולא המזהה |
| `KAFKA_BOOTSTRAP_SERVERS` | באותו מסך → **Bootstrap server**; העתיקו `host:port`, ללא `https://` וללא כתובת Kafka REST |
| `CONFLUENT_CLOUD`, `CONFLUENT_REGION` | פרטי האשכול → Cloud provider ו־Region; במסלול זה `aws` והאזור האמיתי, למשל `us-east-1` |
| `SCHEMA_REGISTRY_URL` | הסביבה → **Schema Registry → Endpoints** → כתובת HTTPS ציבורית |
| `FLINK_COMPUTE_POOL_ID` | הסביבה → **Flink → Compute pools** → ה־pool שנבחר → ID שמתחיל ב־`lfcp-` |
| `TABLEFLOW_REST_URI` | האשכול → **Tableflow → API access → REST Catalog Endpoint**; אפשר להשלים בשלב 12 |

מקורות למסכי ההעתקה: [ארגון](https://docs.confluent.io/cloud/current/security/access-control/hierarchy/organizations/cloud-organization.html), [סביבה](https://docs.confluent.io/cloud/current/security/access-control/hierarchy/cloud-environments.html), [פרטי אשכול](https://docs.confluent.io/cloud/current/clusters/cluster-faq.html), [Schema Registry endpoint](https://docs.confluent.io/cloud/current/sr/faqs-cc.html).

## 5. אשף מקומי ובדיקת התצורה

מתוך `iceberg_workshop`, הריצו:

```powershell
.\.venv\Scripts\python.exe .\setup_confluent.py
.\.venv\Scripts\python.exe .\setup_confluent.py --check
```

האשף אוסף את הפרטים ושומר `.env.confluent` ליד המחברת. הקלדת מפתחות וסודות מוסתרת. אפשר להשלים את פרטי Tableflow בהמשך. השאירו `DEMO_RUN_ID` ריק לריצה חדשה; קידומת הטופיקים צריכה להתאים להרשאות מסעיף 3.

**`--check` בודק רק מבנה ושלמות של הערכים השמורים בקובץ, ומתעלם ממשתני הסביבה של התהליך.** הוא אינו מתחבר לענן ואינו מאמת שהמשאבים קיימים, שהמפתחות תקינים או שיש הרשאות. אל תדפיסו את קובץ התצורה ואל תצרפו אותו ל־Git. במחברת, משתני סביבה שאינם ריקים גוברים על הקובץ; שמותיהם מודפסים כדי שתדעו אילו ערכים מקומיים נעקפו.

לאחר מילוי Tableflow אפשר לדרוש גם את שדותיו:

```powershell
.\.venv\Scripts\python.exe .\setup_confluent.py --check --require-tableflow
```

## 6. סדר ההרצה החיה במחברת

1. ודאו שה־kernel הנכון נבחר. המחברת מוצאת את `.env.confluent` גם מתיקיית `iceberg_workshop` וגם משורש הפרויקט; תא התצורה מדפיס את הנתיב שנבחר. אם קיימים שני קבצים, בחרו אחד במפורש באמצעות משתנה הסביבה `ICEBERG_CONFLUENT_ENV_FILE`. אפשר להריץ תחילה את המסלול המקומי עם שלושת הדגלים `False`; הוא אינו מאמת חיבור חי.
2. כשמוכנים לפעולות הענן, הגדירו בתא הבקרה הראשון:

   ```python
   RUN_LIVE_CLOUD = True
   ALLOW_CREATE_DEMO_TABLES = True
   ALLOW_STOP_STREAM = False
   ```

3. הריצו לפי הסדר עד שלב **8**: שני משפטי `CREATE TABLE` צריכים להגיע ל־`COMPLETED`. אם מעדיפים לבצע DDL ידנית ב־SQL Workspace, השאירו `ALLOW_CREATE_DEMO_TABLES=False` והריצו שם את שני המשפטים שהמחברת מציגה.
4. שלב **9** בודק את סכמות המפתח והערך האמיתיות. שלב **10** מפעיל את ה־INSERT הרציף; המתינו ל־`RUNNING`. שלב **11** שולח את שני האירועים הראשונים ומחייב אישורי מסירה מ־Kafka.
5. **עצרו בשלב 12 לביצוע ידני:** פתחו את הטופיק המעובד ששמו הודפס ב־`CURATED_TOPIC`, בחרו **Enable Tableflow → Apache Iceberg → Use Confluent storage** ואשרו בקונסולה. הפעילו על curated, לא על raw. [המסלול הרשמי](https://docs.confluent.io/cloud/current/topics/tableflow/get-started/quick-start-managed-storage.html).
6. העתיקו את REST Catalog Endpoint והשלימו את זוג מפתחות Tableflow באמצעות האשף. הריצו `--check --require-tableflow`, ואז **רק את תא התצורה בשלב 3** במחברת כדי לטעון את העדכון. אין צורך ליצור טופיקים או לשלוח אירועים שוב. אם החלפתם מפתחות או URI אחרי שכבר נוצר חיבור ל־catalog, קראו `fresh_tableflow_catalog(force=True)` לפני התצפית הבאה.
7. המשיכו לשלבים **13–14**. Tableflow מפרסם snapshots באופן אסינכרוני. אם חלון ההמתנה מסתיים, בדקו את מצב Tableflow בקונסולה והריצו שוב את **תא התצפית בלבד**. timeout אינו הוכחה לאובדן נתונים.
8. רק אחרי שנשמר snapshot עם שני האירועים, המשיכו לשלב **15** לשליחת האירוע השלישי ולתצפית החדשה, ואחריו לשלב **16** לקריאת ה־snapshot הקודם.

הקטלוג משתמש במפתח Tableflow, ב־OAuth ובהרשאות אחסון זמניות. `warehouse` ו־namespace מוגדרים בקוד כמזהה אשכול Kafka. פעולות PyIceberg כאן הן לקריאה בלבד; עדכון הנתונים עובר דרך Kafka ו־Tableflow. אין צורך להזין מפתחות AWS או לשנות את תאי האימות.

## 7. סיום, מצב הריצה ועלויות

**השאירו את ה־kernel פתוח עד לעצירת העבודה.** לפני סגירה, הריצו בתא נפרד `ALLOW_STOP_STREAM = True`, ואז את תא שלב **17** בלבד, כש־`RUN_LIVE_CLOUD` עדיין `True`. אמתו שה־statement של הריצה הגיע ל־`STOPPED`.

המחברת זוכרת אישורי משלוח ומזהי ריצה בזיכרון ה־kernel. Restart Kernel מאבד את המעקב ואינו עוצר את העבודה בענן. אם אירע timeout במשלוח, אל תשלחו שוב אוטומטית ואל תאפסו את המצב; בדקו בקונסולה מה נקלט. אם ה־kernel כבר נסגר, מצאו ועצרו את ה־statement לפי שמו בקונסולת Flink לפני התחלת ריצה נוספת. חזרה לאותו `DEMO_RUN_ID` אינה משחזרת אישורי משלוח.

לאחר שסיימתם את הקריאות: השביתו Tableflow על הטופיק המעובד אם אינו נחוץ, ואז מחקו רק טופיקים, schemas ומפתחות ייעודיים למעבדה שאינכם צריכים. השבתת Tableflow עשויה להביא למחיקת נתונים מנוהלים בהמשך; אל תבצעו ניקוי על משאבים משותפים. [התנהגות Tableflow](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html).

Flink מחויב לפי CFU בזמן שה־statements פועלים; Tableflow לפי שעות שבהן הטופיק מופעל ועיבוד נתונים, בתוספת אחסון, בקשות ותעבורה לפי השימוש. ל־Kafka חיוב נפרד. סגירת המחברת אינה מפסיקה את החיובים האלה. מקורות: [Flink billing](https://docs.confluent.io/cloud/current/billing/dimensions/flink.html), [Tableflow billing](https://docs.confluent.io/cloud/current/billing/dimensions/tableflow.html).
