// Python renders this validated namespace before the model enters Cube's
// schema compiler VM, which deliberately has no Node.js process global.
const namespace = '__LAB_NAMESPACE__';
if (!/^lab_[a-z0-9_]{1,48}$/.test(namespace || '')) {
  throw new Error('CUBE_LAB_NAMESPACE must identify a namespace created by this lab');
}

cube('TicketEvents', {
  sql: `SELECT event_id, ticket_id, event_time_ms, status, priority
        FROM lake.${namespace}.ticket_events`,
  title: 'אירועי פניות שירות',
  description: 'אירועים שעברו את כללי הקבלה ב-Flink ונשמרו בטבלת Iceberg המשותפת. גרעין הנתונים הוא אירוע; אין כאן שחזור של המצב הנוכחי של כל פנייה.',
  dimensions: {
    event_id: { sql: 'event_id', type: 'string', primaryKey: true, public: true,
      title: 'מזהה אירוע', description: 'מפתח ייחודי לאירוע בודד.' },
    ticket_id: { sql: 'ticket_id', type: 'number',
      title: 'מזהה פנייה', description: 'אותה פנייה יכולה להופיע במספר אירועים.' },
    event_time_ms: { sql: 'event_time_ms', type: 'number',
      title: 'זמן האירוע במילישניות', description: 'זמן האירוע במילישניות מאז Unix epoch; אירוע יכול להגיע באיחור.' },
    status: { sql: 'status', type: 'string',
      title: 'סטטוס בעת האירוע', description: 'הסטטוס שנרשם באירוע: open או assigned. אינו בהכרח הסטטוס הנוכחי של הפנייה.' },
    priority: { sql: 'priority', type: 'string',
      title: 'עדיפות בעת האירוע', description: 'העדיפות שנרשמה באירוע לאחר הנרמול ב-Flink: low, medium או high.' },
  },
  measures: {
    event_count: {
      type: 'count',
      title: 'מספר אירועים תקינים',
      description: 'ספירת אירועים שעברו את כללי הקבלה; כמה אירועים של אותה פנייה נספרים בנפרד.',
    },
    ticket_count: {
      sql: 'ticket_id',
      type: 'countDistinct',
      title: 'מספר פניות ייחודיות באירועים',
      description: 'ספירה מדויקת של מזהי פנייה שונים בהיסטוריית האירועים שנבחרה. אין לפרש כמות זו כמספר הפניות הפתוחות כעת.',
    },
  },
  // This exercise queries Doris directly. Nothing is copied to internal Doris
  // tables or materialized as a Cube pre-aggregation.
});
