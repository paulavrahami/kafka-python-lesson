# מחברת 10 — גרף ידע וירטואלי מעל Doris ו־Iceberg

[פתחו את המחברת](10_ontop_doris_virtual_graph_HE.ipynb).

המחברת מסבירה מאפס סמנטיקה, אונטולוגיה, RDF, מיפוי ושאילתות SPARQL. במצב החי היא מקימה סביבת בנק מבודדת, כותבת את שש טבלאות הדוגמה דרך Flink ל־Iceberg, ומפעילה את המסלול:

**SPARQL → Ontop → JDBC → Doris → Iceberg**, עם Polaris כקטלוג ו־MinIO כאחסון.

אפשר להריץ אותה ללא הרצה מוקדמת של מחברות 06–09. אין צורך ב־Cube פעיל, ב־OpenAI או במפתח API. Kafka קיים ב־stack המשותף; נתוני הבנק במחברת זו נטענים באמצעות `INSERT` של Flink ולא דרך מפיק Kafka.

## 1. עדכון הפרויקט והתקנת Python

המחברת וקוד העזר זמינים בענף `codex/ontop-doris-bank-poc`. ב־PowerShell, מתיקיית המאגר הקיימת:

```powershell
cd C:\Users\paula\projects\kafka-python-lesson
git fetch origin
git switch codex/ontop-doris-bank-poc
git pull --ff-only
cd iceberg_workshop
uv pip install --python .venv\Scripts\python.exe -r ontop_bank_poc\requirements.txt
```

אם טרם נוצרה סביבת Python בתוך `iceberg_workshop`:

```powershell
uv python install 3.13.12
uv venv --python 3.13.12 .venv
uv pip install --python .venv\Scripts\python.exe -r ontop_bank_poc\requirements.txt
```

יש לבחור במחברת את **`.venv\Scripts\python.exe`** כ־kernel. התקנה בטרמינל אחר אינה מחליפה את ה־kernel שנבחר. אחרי התקנת חבילות, הפעילו Restart Kernel.

אם `git pull --ff-only` מציג שינויים מקומיים מתנגשים, שמרו אותם לפני פתרון ההתנגשות; אין צורך ב־`reset --hard`. מי שמוריד ZIP צריך לחלץ את **כל המאגר** ולפתוח את `iceberg_workshop`; קובץ המחברת לבדו אינו מכיל את קוד העזר ואת קובצי Compose.

## 2. התחלה במצב לימוד

פתחו `10_ontop_doris_virtual_graph_HE.ipynb` והריצו לפי הסדר. ברירת המחדל:

```python
RUN_LIVE_ONTOP = False
```

במצב זה מוצגים הסברים, תרשימים, האונטולוגיה, המיפויים והשאלות. השלבים החיים מחזירים `OFFLINE_SKIPPED`. **אין בכך אימות של Docker או של חיבור חי**; ערכי הדוגמה מסומנים במפורש כציפיות.

## 3. הכנות להרצה חיה ב־Windows

נדרשים Python 3.12 או 3.13, Docker Desktop עם Linux containers על amd64, ו־**JDK 21**, הכולל גם `java` וגם `javac` ב־PATH. פתחו את Cursor/VS Code מחדש לאחר התקנת Java. בדקו בטרמינל:

```powershell
docker info
docker compose version
java -version
javac -version
```

ל־Doris נדרשת הגדרת Linux `vm.max_map_count=2000000`. ב־Docker Desktop עם WSL2 בדקו תחילה:

```powershell
wsl -d docker-desktop -u root -- sysctl vm.max_map_count
```

אם נמוך מהערך הנדרש, אפשר להגדירו בתוך מכונת ה־Linux של Docker:

```powershell
wsl -d docker-desktop -u root -- sysctl -w vm.max_map_count=2000000
```

ההגדרה עשויה להזדקק לעדכון אחרי הפעלה מחדש. הפקודות מתאימות ל־WSL2; אם ההפצה `docker-desktop` אינה קיימת, בדקו את תצורת Docker Desktop במקום להפעיל פקודות באקראי. בשרת Linux ההגדרה מתבצעת במארח Docker באמצעות `sudo sysctl -w vm.max_map_count=2000000`.

הסביבה מפעילה כמה שירותים במקביל, ובבדיקת ההסקה פועלים זמנית שני מופעי Ontop. ודאו שיש משאבי זיכרון ודיסק פנויים. ההורדה והבנייה הראשונות תלויות ברשת ועלולות להימשך מספר דקות. `ontop_lab.prerequisites()` במחברת מציג את משאבי Docker והאבחון בפועל, בלי לשנות הגדרות מערכת.

## 4. הרצה חיה, שלב אחר שלב

אם כבר הרצתם במצב לימוד, הפעילו את תא הניקוי אם טרם הופעל, ואז **Restart Kernel**. גם אחרי ניקוי מוצלח צריך kernel חדש לפני יצירת ריצה חדשה. בתא ההגדרות שנו:

```python
RUN_LIVE_ONTOP = True
BUILD_RUNTIME = True
BUILD_STACK = True
```

הריצו מלמעלה למטה. סדר הפעולות הוא:

1. תכנון ובדיקת דרישות מקדימות.
2. הורדת MySQL Connector/J 8.4.0, משיכת Ontop 5.5.0 ובניית התאמת Java מצומצמת ל־Doris.
3. הכנת שש הטבלאות במרחב שמות חדש וייצוא מטא־דאטה אמיתי דרך JDBC.
4. הפעלת Ontop. כתובת SPARQL בפועל מופיעה בפלט; נבחר פורט פנוי ב־localhost.
5. שאילתות קשרים וסיכומים, והצגת ה־SQL ש־Ontop יצר בפועל.
6. עשר השוואות SPARQL מול SQL וערכי הייחוס.
7. שלוש בקרות עם/בלי אונטולוגיה: הלקוחות נשארים, הסיווגים המוסקים משתנים.
8. הוספת פיקדון אחד בסך 123.45 ש״ח דרך Flink, רענון מפורש של טבלת Doris ובדיקה דרך אותו מופע Ontop.
9. שאלות נוספות לפי בחירתכם, ואז תא הניקוי בסוף.

המחברת משאירה את נקודת הגישה פעילה בין התאים. **Run All מפעיל גם את תא הניקוי האחרון**. כדי להתנסות בשאילתות נוספות, עצרו לפני תא הניקוי והריצו אותו בסיום.

## 5. מה אמור להתקבל?

לפני שינוי המקור, בתאריך הדוגמה 15.12.2026 ובמטבע ILS:

| סניף | יתרת פיקדונות | יתרת הלוואות | אירועי שירות | פניות ייחודיות |
|---|---:|---:|---:|---:|
| 101 | 20,000.00 | 35,000.00 | 3 | 2 |
| 202 | 40,000.00 | 60,000.00 | 3 | 2 |

עם האונטולוגיה: ארבעה עובדים ושמונה מוצרים פיננסיים. בלי האונטולוגיה: שתי שאילתות מחלקת־העל מחזירות אפס, ושני הלקוחות הממופים נשארים נגישים.

אחרי השינוי: סניף 101 מציג **20,123.45** בפיקדונות, שלושה פיקדונות במקום שניים, וסך המוצרים הפיננסיים הופך ל־**9**. סניף 202 אינו משתנה. לכן אין להריץ שוב את בדיקות הייחוס המקוריות על הנתונים שכבר השתנו.

`LIVE_VIRTUAL_GRAPH_VERIFIED` נרשם ב־`report.json` של הריצה רק לאחר **10 + 3 + 1** בדיקות מוצלחות. פלט המחברת הוא התוצאה של הריצה שלכם; הצלחת הריצה ההיסטורית אינה מחליפה אותה.

## 6. התאימות שנבדקה והגבולות שלה

המחברת משתמשת בשתי ההתאמות שנדרשו בניסוי: קובץ מטא־דאטה של שש הטבלאות, ומתאם המצמצם שינוי דיאלקט להמרה למחרוזת ב־SQL של Doris. היא אינה מעתיקה את נתוני המקור למסד RDF.

תאימות MySQL לבדה לא הספיקה. [ניסוי ההיתכנות החי](https://github.com/paulavrahami/kafka-python-lesson/actions/runs/49890938499) עבר על Docker/Linux, בגרסאות המקובעות ובשאילתות שהוגדרו. אין זו הבטחה לכל פקודות SPARQL או לכל גרסאות Doris/Ontop.

המשתמש הטכני של Ontop מקבל `SELECT` על שש טבלאות המעבדה. **אין במסלול זה הרשאות של מנהלי סניפים**. מדיניות Cube במחברת 08 אינה נאכפת אוטומטית על חיבור אחר ל־Doris. `FILTER` שמוזן בידי המשתמש אינו מנגנון אבטחה.

**אימות המחברת:** [ריצת Jupyter מ־17.12.2026](https://github.com/paulavrahami/kafka-python-lesson/actions/runs/49986935886) עברה במצב לימוד ב־Windows וב־Linux, ובמצב חי על Docker/Linux. [סיכום התוצאות](validation/10_ontop_doris_virtual_graph_HE.json). ההרצה החיה ב־Windows אינה חלק מהבדיקה הזו.

## 7. ניקוי ואבחון

תא הניקוי משתמש ב־`ontop_lab.cleanup()` ועוצר רק את הסביבה שהריצה הזו יצרה. הוא שומר את הראיות ואת ה־volumes; אין `docker system prune` ואין מחיקה כללית של סביבות אחרות.

אם ההכנה נכשלה אחרי התחלתה, הפעילו את תא הניקוי, Restart Kernel והרצה עם מזהה חדש. אל תאפסו דגלים ואל תשלחו שוב `INSERT` שתוצאתו אינה ודאית.

| סימפטום | מה בודקים |
|---|---|
| `docker info` נתקע או מחזיר HTTP 500 | הפעילו מחדש Docker Desktop והמתינו ל־Engine תקין לפני הכנת נתונים |
| `java` קיים אך `javac` חסר | הותקן JRE במקום JDK, או ש־PATH אינו מעודכן |
| `PREREQUISITES_FAILED` | קראו את רשימת השגיאות; אין לעקוף אותה באמצעות שינוי דגלי מצב |
| קובצי JAR/manifest חסרים או אינם תואמים | הריצו התקנת runtime עם `BUILD_RUNTIME=True` |
| הכנה או INSERT כבר נוסו | ניקוי ממוקד ויצירת ריצה חדשה; אין שליחה חוזרת |
| תוצאות שונות אחרי הוספת הפיקדון | השתמשו בציפיות שאחרי השינוי: 20,123.45 ו־9 מוצרים |

הדו״ח, התוצאות וה־SQL שנוצר נשמרים בתיקיית `OUTPUT_DIR` שהמחברת מדפיסה. קובצי ההרשאות הזמניים מוסרים בניקוי; אין לפרסם קובצי `.env` או להעתיק סיסמאות לפלט.

## מקורות

- [Ontop — מדריך ומסלול SPARQL ל־SQL](https://ontop-vkg.org/guide/)
- [Ontop — MySQL](https://ontop-vkg.org/guide/databases/mysql)
- [Doris — חיבור בפרוטוקול MySQL](https://doris.apache.org/docs/4.x/connection-integration/mysql-proto/)
- [W3C — RDF 1.1 Primer](https://www.w3.org/TR/rdf11-primer/)
- [W3C — OWL 2 Profiles, ובפרט OWL 2 QL](https://www.w3.org/TR/owl2-profiles/)
- [W3C — SPARQL 1.1 Query](https://www.w3.org/TR/sparql11-query/)
