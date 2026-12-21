<div dir="rtl" lang="he">

<h1>מחברות 07–08: מגשי נתונים בנקאיים, שירות והרשאות מנהלים</h1>

<p>שתי המחברות משתמשות בנתונים סינתטיים, ב־Cube מעל Doris ו־Iceberg, ובצ׳אט Gradio בעברית. שאלות בשפה טבעית עוברות דרך OpenAI ושרת MCP מקומי של המעבדה. אין צורך בחשבון בנק, בטוקן בנקאות פתוחה או ב־Cube Cloud.</p>

<h2>איזו מחברת להריץ?</h2>

<table dir="rtl">
<thead><tr><th>מחברת</th><th>מטרה</th><th>מה המשתמש רואה</th></tr></thead>
<tbody>
<tr><td><a href="07_cube_bank_data_products_HE.ipynb">07_cube_bank_data_products_HE.ipynb</a></td><td>חמישה מגשי נתונים ושאלות בשפה טבעית</td><td>שני הלקוחות ושני הסניפים; אין סינון שורות לפי מנהל</td></tr>
<tr><td><a href="08_cube_branch_permissions_HE.ipynb">08_cube_branch_permissions_HE.ipynb</a></td><td>אותם מוצרים עם התחברות והרשאות</td><td>כל מנהל רואה רק את הלקוח, הנציג והנתונים של הסניף שלו</td></tr>
</tbody>
</table>

<p><strong>כל מחברת עצמאית.</strong> אין צורך להפעיל קודם את 06, ואין צורך להשלים את 07 כדי להפעיל את 08. בכל התחלה נוצרים namespace ופרויקטי Compose ייחודיים. מומלץ לסיים ולנקות את 07 לפני הפעלת 08 כדי לפנות משאבי Docker.</p>

<h2>1. עדכון המאגר והתקנת הספריות</h2>

<p>מתוך שורש העותק המקומי של <code dir="ltr">kafka-python-lesson</code>, בדקו תחילה אם יש שינויים מקומיים:</p>

<pre dir="ltr"><code>git status --short
git pull --ff-only
</code></pre>

<p>אם Git מסרב לעדכן בגלל שינויים מקומיים, שמרו אותם לפני המיזוג. אין צורך למחוק מחברות, לבצע reset או למחוק את שירותי Docker הקיימים כדי לקבל את הקוד החדש.</p>

<p>הפעילו Docker Desktop וודאו ש־Compose זמין:</p>

<pre dir="ltr"><code>docker version
docker compose version
</code></pre>

<p>נדרשת סביבת Python 3.12 ומעלה. אפשר להשתמש בסביבת הסדנה הקיימת. אם עדיין אין סביבת <code dir="ltr">.venv</code>, צרו אותה:</p>

<pre dir="ltr"><code>uv venv --python 3.13 .venv
</code></pre>

<p>התקנה ב־PowerShell, מתוך שורש המאגר:</p>

<pre dir="ltr"><code>uv pip install --python .venv\Scripts\python.exe -r iceberg_workshop\cube_bank_lab\requirements.txt
</code></pre>

<p>ב־macOS או Linux הנתיב הוא <code dir="ltr">.venv/bin/python</code>. קובץ הדרישות משתמש בתלויות של מחברת Cube, ובכללן MCP, Gradio ו־python-dotenv.</p>

<p>בחרו ב־VS Code או Cursor את ה־kernel של אותה סביבה. התא הראשון במחברת מציג <code dir="ltr">sys.executable</code> ומוודא שהגרסאות הנדרשות מותקנות <strong>לפני הפעלת Docker</strong>. לאחר התקנת ספריות או בתחילת ריצה חדשה הפעילו <strong>Restart Kernel</strong> והריצו מהתחלה. לעדכון ממוקד של תיקון הצ׳אט בזמן שהמעבדה כבר פועלת, השתמשו ב<a href="#bank-chat-model-turns">רענון הממשק המתואר בהמשך</a>, השומר על אובייקט המעבדה הקיים.</p>

<h2>2. הגדרת OpenAI במחשב שלכם</h2>

<p>הוסיפו לקובץ <code dir="ltr">.env</code> בשורש המאגר, או לקובץ <code dir="ltr">iceberg_workshop/.env</code>:</p>

<pre dir="ltr"><code>OPENAI_API_KEY=your_api_key_here
OPENAI_MODEL=gpt-5.4-mini
</code></pre>

<p>החליפו את ערך הדוגמה במפתח המקומי שלכם. משתנה סביבה לא ריק מקבל קדימות, אחריו קובץ ההגדרות בתיקיית הסדנה ואחריו הקובץ בשורש המאגר. המחברת מציגה את מקור ההגדרה ואת עצם זמינות המפתח, בלי להציג את ערכו.</p>

<p><strong>אין קריאת OpenAI בזמן טעינת ההגדרות, הקמת השירותים, בדיקות המדדים או רענון הקטלוג.</strong> הבקשה הראשונה נשלחת כאשר שולחים שאלה בצ׳אט. תא שאלת הדוגמה הישירה כבוי כברירת מחדל. כאשר שולחים שאלה, השאלה, הגדרות הכלים ותוצאות הנתונים המותרות נשלחות ל־OpenAI לצורך ניסוח התשובה.</p>

<p>אפשר להריץ את כל בדיקות התשתית ולעיין בקטלוג ללא מפתח. לאחר הוספת המפתח הריצו מחדש את תא ההגדרות ואת תא פתיחת Gradio. אין תא <code dir="ltr">getpass</code> שממתין לקלט נסתר.</p>

<h2>3. הרצה חיה, לפי הסדר</h2>

<ol>
<li>פתחו את 07 למצב פתוח או את 08 למצב מוגבל. השאירו <code dir="ltr">RUN_LIVE_BANK=True</code>, שהיא ברירת המחדל.</li>
<li>הריצו את בדיקת הסביבה ואת יצירת אובייקט המעבדה. שמות הריצה ונתיבי הלוגים יוצגו.</li>
<li>בדקו את נתוני הדוגמה ואת השיוך לקוח–נציג–מנהל. זהו פלט מקומי צפוי, לא תוצאה חיה.</li>
<li>הפעילו <code dir="ltr">lab.prepare(build=True)</code>. ההקמה משתמשת בפרויקט בסיס מבודד, בוחרת פורטים פנויים וטוענת את שש טבלאות Iceberg פעם אחת באמצעות Flink במצב batch. אין בתרגיל זרם Kafka מתמשך.</li>
<li>הפעילו Cube ובצעו <code dir="ltr">lab.verify()</code>. ההשוואות הן מול נתוני Cube, SQL ישיר ב־Doris וחישובי Python. ב־08 נבדקות גם הפרדת הזהויות ובקשות אסורות.</li>
<li>הריצו את תאי MCP: גילוי מוצרים, קטלוג מדדים, שאילתת שירות והסבר SQL. כולם עובדים ללא LLM.</li>
<li>טענו את הגדרות OpenAI ופתחו Gradio. השירות מקומי, ללא קישור שיתוף ציבורי, והתא אינו חוסם את המשך המחברת.</li>
</ol>

<p>הבנייה הראשונה עשויה להוריד images ותלויות ולהימשך מספר דקות. אם שלב נכשל, השאירו את אובייקט <code dir="ltr">lab</code> בזיכרון כדי שתא הניקוי יוכל לעצור בדיוק את המשאבים של אותה ריצה.</p>

<h2>4. הנתונים והתוצאות הצפויות</h2>

<table dir="rtl">
<thead><tr><th>סניף</th><th>מנהל</th><th>נציג</th><th>לקוח</th><th>פיקדונות</th><th>הלוואות</th><th>שירות</th></tr></thead>
<tbody>
<tr><td>101, תל אביב</td><td><code dir="ltr">manager_101</code></td><td><code dir="ltr">R101</code>, Roni Dayan</td><td><code dir="ltr">C001</code>, Noa Cohen</td><td>20,000 ש״ח</td><td>35,000 ש״ח</td><td>3 אירועים, 2 פניות ייחודיות</td></tr>
<tr><td>202, חיפה</td><td><code dir="ltr">manager_202</code></td><td><code dir="ltr">R202</code>, Maya Levi</td><td><code dir="ltr">C002</code>, Uri Levi</td><td>40,000 ש״ח</td><td>60,000 ש״ח</td><td>3 אירועים, 2 פניות ייחודיות</td></tr>
</tbody>
</table>

<p>היתרות הן תמונת מצב סינתטית ב־ILS ל־15.12.2026. במצב הפתוח יש 2 לקוחות, 4 פיקדונות, 4 הלוואות, 6 אירועי שירות ו־4 פניות ייחודיות. לכל אירוע שירות נשמרים גם <code dir="ltr">customer_id</code> וגם <code dir="ltr">representative_id</code>; תקינות השיוך לנציג ולמנהל נבדקת לפני הטעינה.</p>

<p>חמשת המגשים העסקיים הם <code dir="ltr">Customers</code>, <code dir="ltr">Deposits</code>, <code dir="ltr">Loans</code>, <code dir="ltr">Service</code> ו־<code dir="ltr">Customer360</code>. לצידם יש שני מבטי שיוך: <code dir="ltr">Representatives</code> ו־<code dir="ltr">BranchManagers</code>. הקטלוג חושף שבעה Views ציבוריים; קוביות הבסיס נשארות פרטיות.</p>

<p><code dir="ltr">Customer360</code> מסכם פיקדונות, הלוואות ושירות בנפרד לפני החיבור ללקוח. כך נמנעת מכפלת שורות שמכפילה יתרות. במגש השירות סופרים אירועים בנפרד מפניות ייחודיות. עדיפות וסטטוס הם הערכים בעת האירוע, ולא הבטחה למצב העדכני של הפנייה. אין לסכום distinct counts של קבוצות חופפות.</p>

<h2>5. התחברות ובדיקת הרשאות במחברת 08</h2>

<p>תא פתיחת Gradio מציג למפעיל המחברת שתי סיסמאות הדגמה אקראיות, שנוצרו לריצה הנוכחית. התחברו עם שם המשתמש והסיסמה המתאימים; אין צורך ליצור חשבון נוסף. השרת משתמש במנגנון <code dir="ltr">auth</code> של Gradio ובשם המשתמש המאומת, ולא ברשימת בחירה של זהויות.</p>

<p>כדי להשוות שני מנהלים במקביל, השתמשו בפרופילי דפדפן נפרדים או בחלון רגיל ובחלון פרטי. שני טאבים באותו פרופיל עשויים לחלוק cookies. שלחו בשני החשבונות את אותה שאלה, ללא מספר סניף:</p>

<blockquote>כמה אירועי שירות וכמה פניות ייחודיות יש, לפי לקוח ונציג? הצג גם את ה־SQL.</blockquote>

<p>המנהל הראשון צריך לקבל את <code dir="ltr">C001 / R101</code>, והשני את <code dir="ltr">C002 / R202</code>. בכל תשובה צריכים להופיע 3 אירועים ו־2 פניות ייחודיות. כעת בקשו מהמנהל הראשון את נתוני <code dir="ltr">C002</code>; אין להחזיר נתוני לקוח זה. תאי האימות מבצעים את הבדיקה גם ישירות דרך MCP, בלי להסתמך על התנהגות המודל.</p>

<p>השרת מנפיק JWT קצר־חיים עם הזהות הידועה, ו־Cube מפעיל מדיניות סינון שורות. ה־MCP מקבל טוקן session, ולא את סוד החתימה. המשתמש אינו יכול להרחיב הרשאות באמצעות מסנן עסקי או הוראה בשפה טבעית. מטא־נתוני המוצרים עשויים להיות זהים בין המנהלים; השורות והסיכומים חייבים להיות מוגבלים לזהות.</p>

<p><strong>היקף ההדגמה:</strong> זוהי מערכת התחברות מקומית ללימוד. בעל המחשב וה־kernel הוא מנהל המעבדה, והוא יכול להנפיק זהויות בדיקה, לקרוא את כל fixtures ולבצע SQL. מנהל סניף משתמש בממשק המאומת בלבד; שיתוף המחברת או גישה למחשב המארח אינם חלק מגבול ההרשאות. חיבור למערכת זהויות ארגונית ולתשתית ייצור הוא עבודה נפרדת.</p>

<p><strong>השוואת יתרות בסעיף 9א של מחברת 08:</strong> מפעיל המחברת יכול להציג תרשים עמודות של פיקדונות והלוואות לשני הסניפים, בתאריך חתך אחד ובמטבע ILS. במצב חי התא מבצע שתי קריאות MCP נפרדות, אחת בכל זהות מנהל, ומחבר את התוצאות רק אחרי שאימת שכל קריאה החזירה את הסניף המותר לה. ההשוואה אינה משנה את הרשאות מנהלי הסניפים ב־Gradio. במצב עיון התרשים מסומן <code dir="ltr">OFFLINE_SYNTHETIC_PREVIEW</code>; כשל בקריאה חיה עוצר את ההשוואה ואינו מוחלף בנתוני דוגמה. התרשים אינו דורש OpenAI או התקנת ספריית גרפים.</p>

<h2>6. איך רואים את הקטלוג ואת הראיות?</h2>

<p>פתחו ב־Gradio את לשונית הקטלוג ולחצו על רענון. תראו את המוצרים, המדדים, הממדים והתיאורים שהוחזרו דרך MCP מ־Cube, עם מזהי שדות בכיווניות משמאל לימין. רענון אינו דורש OpenAI. כל שאלה בצ׳אט היא עצמאית, ולכן ציינו בכל פעם את הלקוח או הפילוח הרצוי.</p>

<p>פתחו את אזור הראיות לאחר התשובה. השאילתה הסמנטית ותוצאות הכלים מתארות את הקריאה שבוצעה. SQL יופיע אם המודל הפעיל <code dir="ltr">explain_query</code>; אפשר לבקש במפורש “הצג גם SQL”. זהו SQL ש־Cube יצר. הסבר SQL לבדו אינו הוכחה שהנתונים נקראו; הנתונים מגיעים מקריאה מוצלחת ל־<code dir="ltr">query_metrics</code>.</p>

<p>שאלות נוספות לתרגול: “כמה לקוחות יש בכל סניף?”, “מה סך הפיקדונות וההלוואות לכל לקוח, ובאיזה תאריך ומטבע?”, “מי הנציגים הכפופים לי?”, ו־“הצג לקוח 360 עם יתרות וסיכום שירות”.</p>

<h2>7. מצב עיון ללא Docker</h2>

<p>שנו בתא הבקרה את <code dir="ltr">RUN_LIVE_BANK=False</code>, או הגדירו <code dir="ltr">CUBE_BANK_LIVE=0</code> בסביבת התהליך שמפעיל את ה־kernel. דגל זה אינו נקרא מקובץ OpenAI; הוא דגל הרצה של המחברת.</p>

<p>במצב זה נבדקים נתוני הדוגמה ומוצגות תוכנית ושאילתות לדוגמה. לא מופעלים Docker, MCP, Gradio או OpenAI. דוח הסיום מציג <code dir="ltr">OFFLINE_WALKTHROUGH</code> ואינו מציג אישור הרצה חיה.</p>

<h2>8. סיום, הרצה מחדש ואבחון</h2>

<p>בסיום שנו <code dir="ltr">CLEAN_UP_NOW=True</code> <strong>בתא הניקוי האחרון</strong> והריצו אותו. תחילה נסגר Gradio, ואז נעצרים ומוסרים הקונטיינרים והרשתות של שני פרויקטי הריצה בלבד. Volumes ותוצרי הלוג נשמרים. אין שימוש ב־<code dir="ltr">down -v</code> או במחיקה גורפת של Docker.</p>

<p>לאחר הניקוי הפעילו Restart Kernel ו־Run All לריצה חדשה. אם טעינת הנתונים כבר נוסתה ונכשלה, אל תשלחו שוב INSERT לאותו namespace. השתמשו בניקוי הממוקד ואז התחילו ריצה חדשה.</p>

<table dir="rtl">
<thead><tr><th>בעיה</th><th>מה לבדוק</th></tr></thead>
<tbody>
<tr><td>ספרייה חסרה או גרסה שונה</td><td>נתיב <code dir="ltr">sys.executable</code>, התקנת requirements באותה סביבה, Restart Kernel</td></tr>
<tr><td>Docker אינו זמין</td><td>Docker Desktop פועל ופקודות <code dir="ltr">docker version</code> ו־<code dir="ltr">docker compose version</code> מצליחות</td></tr>
<tr><td>הבנייה נכשלה בהורדה</td><td>קראו את הלוג המקורי. כשל הורדת image או קובץ אינו אישור שהאינטגרציה נבדקה</td></tr>
<tr><td>שלב קודם חסר</td><td>הריצו לפי הסדר; אין לשנות ידנית את <code dir="ltr">BANK_STAGE</code> כדי לעקוף בדיקה</td></tr>
<tr><td>אין שאלה פעילה בצ׳אט</td><td>מצב המפתח בתא ההגדרות; הקטלוג יכול לפעול גם כאשר שאלות חסומות ללא מפתח</td></tr>
<tr><td><code dir="ltr">No final answer after 6 model turns</code></td><td><a href="#bank-chat-model-turns">עדכון קוד הצ׳אט ורענון Python ו־Gradio בלבד</a>, תוך שמירת המעבדה הפעילה</td></tr>
<tr><td>08 מציגה אותו מנהל בשני חלונות</td><td>השתמשו בפרופילי דפדפן נפרדים או בחלון פרטי כדי להפריד cookies</td></tr>
<tr><td>לקוח זר מחזיר רשימה ריקה</td><td>זו התוצאה הצפויה כאשר הזהות מוגבלת לסניף אחר; בדקו גם שאילתה על הלקוח המותר</td></tr>
</tbody>
</table>

<h3 id="bank-chat-model-turns">הצ׳אט מציג No final answer after 6 model turns</h3>

<p>ההודעה אומרת שהמודל מיצה את סבבי בחירת הכלים לפני שהפיק תשובה סופית. כאשר בדיקות Cube ו־MCP כבר עברו וה־kernel עדיין מחזיק את <code dir="ltr">lab</code>, אפשר לקבל את תיקון הצ׳אט בלי להקים שוב את השירותים או לטעון שוב את הנתונים.</p>

<ol>
<li>לאחר שהבקשה הפעילה בצ׳אט הסתיימה, עדכנו בטרמינל מתוך שורש המאגר:</li>
</ol>

<pre dir="ltr"><code>git status --short
git pull --ff-only
</code></pre>

<p>המשיכו לאחר שהעדכון הסתיים בהצלחה. שמרו את ה־kernel הפעיל. בתא Python חדש באותה מחברת הריצו:</p>

<pre dir="ltr"><code>import importlib

if globals().get("BANK_CHAT") is not None:
    BANK_CHAT.close()
    BANK_CHAT = None

import cube_bank_lab.natural_language as bank_nl
import cube_bank_lab.chat_ui as bank_ui

importlib.invalidate_caches()
bank_nl = importlib.reload(bank_nl)
bank_ui = importlib.reload(bank_ui)
</code></pre>

<ol start="2">
<li>הריצו מחדש <strong>רק את תא הקוד בסעיף 11</strong>, שמייבא <code dir="ltr">launch_chat_interface</code> ויוצר את <code dir="ltr">BANK_CHAT</code> עם <code dir="ltr">issuer=lab.auth</code>. במחברת 08 כותרת הסעיף היא “פותחים Gradio ונכנסים כמנהל”; במחברת 07 היא “פותחים צ׳אט וקטלוג ב־Gradio”. אם שיניתם גם את <code dir="ltr">.env</code>, הריצו קודם את תא ההגדרות בסעיף 10.</li>
<li>פתחו את כתובת Gradio החדשה שהודפסה. ב־08 התחברו עם פרטי ההדגמה של אותה ריצה, המוצגים שוב בתא. אובייקט <code dir="ltr">lab.auth</code> נשמר, ולכן זהויות המנהלים והסיסמאות של הריצה נשארות בתוקף.</li>
<li>פתחו “קטלוג מגשי הנתונים” ולחצו “רענון הקטלוג”. הפעולה קוראת את ההגדרות דרך MCP באותה זהות מאומתת, ללא OpenAI וללא צורך במפתח. לאחר מכן נסו שוב שאלה בצ׳אט.</li>
</ol>

<p><strong>הרענון סוגר רק את Gradio וטוען מחדש את שני מודולי הצ׳אט של Python.</strong> השאירו את <code dir="ltr">lab</code> ואת שירותי Docker פעילים, ואת <code dir="ltr">CLEAN_UP_NOW=False</code>. לצורך תיקון זה אין להריץ <code dir="ltr">Run All</code>, את תא יצירת <code dir="ltr">lab</code>, את <code dir="ltr">lab.prepare()</code> או את תא הניקוי.</p>

<p>הקוד המעודכן טוען מראש דרך MCP את כל הגדרות המוצרים המורשים לזהות המאומתת של הבקשה, לפני הפנייה הראשונה למודל. ברירת המחדל נשארת עד שישה סבבי מודל. אם מגיעים לסבב האחרון, הוא מוקדש לסיכום ללא הפעלת כלים נוספים, בתוך מכסת הבקשות הקיימת. מגבלות קריאות הכלים וזמן הריצה נשמרות. תשובת נתונים דורשת קריאת <code dir="ltr">query_metrics</code> מוצלחת באותה שאלה; כשל בהפקת תשובה תקינה עדיין מוצג כאבחון כשל.</p>

<p>אם הבקשה עדיין נכשלת, פתחו “פרטי הבקשה: שאילתות, SQL, קריאות MCP וטוקנים” ובדקו את האבחון ואת קריאות הכלים של אותה בקשה, כולל האם <code dir="ltr">query_metrics</code> הצליח. שמרו את הודעת השגיאה ואת שם המודל לצורך בירור. רענון הקטלוג מוכיח את מסלול הקטלוג בלבד; בדיקת OpenAI חיה מתבצעת כששולחים שאלה בפועל מהמחשב שלכם.</p>

<p>לפני שמירת מחברת ל־Git נקו outputs. אל תכללו קובצי <code dir="ltr">.env</code>, טוקנים או סיסמאות שנוצרו בזמן הריצה. קובצי המקור והמחברות המסופקים אינם כוללים פלטי ריצה או מפתחות.</p>

<h2>איורים ומקורות</h2>

<p>בכל מחברות הסדנה, 01–10 כולל הווריאנטים, יש איור ארכיטקטורה מתאים. האיורים מוטמעים במחברות כ־attachment או, במחברת Ontop מספר 09, כ־SVG בתוך התא, ולכן אינם תלויים בשירות תרשימים חיצוני. קוד המעבדה עדיין דורש את המאגר המלא. קובצי SVG/PNG של האיורים החדשים נמצאים בתיקיית <a href="assets/README.md">assets</a>.</p>

<ul>
<li><a href="cube_bank_lab/data.py">נתוני הדגמה וחוזי שיוך</a>, <a href="cube_bank_lab/models.py">מודל המדדים וה־Views</a>, <a href="cube_bank_lab/lab.py">מחזור חיי הריצה והבדיקות</a>.</li>
<li><a href="https://docs.cube.dev/docs/data-modeling/access-control/context">Cube — Security context</a> ו־<a href="https://docs.cube.dev/docs/data-modeling/access-control/row-level-security">Row-level security</a>.</li>
<li><a href="https://docs.cube.dev/reference/data-modeling/view">Cube — Views reference</a>.</li>
<li><a href="https://gradio.app/docs/gradio/blocks">Gradio — Blocks.launch / auth</a> ו־<a href="https://gradio.app/main/docs/gradio/request">Request.username</a>.</li>
<li><a href="https://modelcontextprotocol.io/docs/learn/architecture">MCP — Architecture</a>.</li>
</ul>

</div>
