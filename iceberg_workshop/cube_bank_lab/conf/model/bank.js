// Generated from cube_bank_lab.models; no credentials are embedded.
// Production mode + private base cubes + view policies are required.

cube('BankCustomersBase', {
  public: false,
  sql: `SELECT c.customer_id, c.customer_name, c.branch_id,
  c.representative_id, r.representative_name, r.manager_id,
  m.manager_name, m.branch_name, c.snapshot_date, c.currency
FROM lake.lab_preview.customers c
JOIN lake.lab_preview.representatives r
  ON r.representative_id = c.representative_id AND r.branch_id = c.branch_id
JOIN lake.lab_preview.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = c.branch_id`,
  title: "מגש לקוחות",
  description: "לקוח אחד בתאריך החתך; השיוך לנציג ולמנהל חד־ערכי.",
  measures: {
  "customer_count": {
    "title": "מספר לקוחות",
    "type": "count"
  }
},
  dimensions: {
  "customer_id": {
    "sql": "customer_id",
    "type": "string",
    "title": "מזהה לקוח",
    "primaryKey": true,
    "public": true
  },
  "customer_name": {
    "sql": "customer_name",
    "type": "string",
    "title": "שם לקוח"
  },
  "branch_id": {
    "sql": "branch_id",
    "type": "string",
    "title": "מזהה סניף"
  },
  "branch_name": {
    "sql": "branch_name",
    "type": "string",
    "title": "שם סניף"
  },
  "representative_id": {
    "sql": "representative_id",
    "type": "string",
    "title": "מזהה נציג"
  },
  "representative_name": {
    "sql": "representative_name",
    "type": "string",
    "title": "שם נציג"
  },
  "manager_id": {
    "sql": "manager_id",
    "type": "string",
    "title": "מזהה מנהל"
  },
  "manager_name": {
    "sql": "manager_name",
    "type": "string",
    "title": "שם מנהל"
  },
  "snapshot_date": {
    "sql": "snapshot_date",
    "type": "time",
    "title": "תאריך חתך"
  },
  "currency": {
    "sql": "currency",
    "type": "string",
    "title": "מטבע"
  }
},
});

view('Customers', {
  public: true,
  title: "מגש לקוחות",
  description: "לקוח אחד בתאריך החתך; השיוך לנציג ולמנהל חד־ערכי.",
  access_policy: [
    { group: 'demo_all', member_level: { includes: '*' },
      row_level: { allow_all: true } },
    { group: 'branch_manager', member_level: { includes: '*' },
      row_level: { filters: [
        { member: 'branch_id', operator: 'equals',
          values: [securityContext.branch_id] }
      ] } },
  ],
  cubes: [{ join_path: BankCustomersBase, includes: [
  "customer_count",
  "customer_id",
  "customer_name",
  "branch_id",
  "branch_name",
  "representative_id",
  "representative_name",
  "manager_id",
  "manager_name",
  "snapshot_date",
  "currency"
] }],
});

cube('BankDepositsBase', {
  public: false,
  sql: `SELECT f.deposit_id, f.balance, f.snapshot_date, f.currency,
  c.customer_id, c.customer_name, c.branch_id,
  c.representative_id, r.representative_name, r.manager_id,
  m.manager_name, m.branch_name
FROM lake.lab_preview.deposits f
JOIN lake.lab_preview.customers c ON c.customer_id = f.customer_id
  AND c.snapshot_date = f.snapshot_date AND c.currency = f.currency
JOIN lake.lab_preview.representatives r
  ON r.representative_id = c.representative_id AND r.branch_id = c.branch_id
JOIN lake.lab_preview.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = c.branch_id`,
  title: "מגש פיקדונות",
  description: "פיקדון אחד בתאריך החתך 2026-12-15, במטבע ILS; יתרות אינן מצטברות לאורך זמן.",
  measures: {
  "deposit_count": {
    "title": "מספר פיקדונות",
    "type": "count"
  },
  "total_balance": {
    "title": "סך יתרה בשקלים",
    "sql": "balance",
    "type": "sum"
  }
},
  dimensions: {
  "deposit_id": {
    "sql": "deposit_id",
    "type": "string",
    "title": "מזהה פיקדון",
    "primaryKey": true,
    "public": true
  },
  "customer_id": {
    "sql": "customer_id",
    "type": "string",
    "title": "מזהה לקוח"
  },
  "customer_name": {
    "sql": "customer_name",
    "type": "string",
    "title": "שם לקוח"
  },
  "branch_id": {
    "sql": "branch_id",
    "type": "string",
    "title": "מזהה סניף"
  },
  "branch_name": {
    "sql": "branch_name",
    "type": "string",
    "title": "שם סניף"
  },
  "representative_id": {
    "sql": "representative_id",
    "type": "string",
    "title": "מזהה נציג"
  },
  "representative_name": {
    "sql": "representative_name",
    "type": "string",
    "title": "שם נציג"
  },
  "manager_id": {
    "sql": "manager_id",
    "type": "string",
    "title": "מזהה מנהל"
  },
  "manager_name": {
    "sql": "manager_name",
    "type": "string",
    "title": "שם מנהל"
  },
  "snapshot_date": {
    "sql": "snapshot_date",
    "type": "time",
    "title": "תאריך חתך"
  },
  "currency": {
    "sql": "currency",
    "type": "string",
    "title": "מטבע"
  }
},
});

view('Deposits', {
  public: true,
  title: "מגש פיקדונות",
  description: "פיקדון אחד בתאריך החתך 2026-12-15, במטבע ILS; יתרות אינן מצטברות לאורך זמן.",
  access_policy: [
    { group: 'demo_all', member_level: { includes: '*' },
      row_level: { allow_all: true } },
    { group: 'branch_manager', member_level: { includes: '*' },
      row_level: { filters: [
        { member: 'branch_id', operator: 'equals',
          values: [securityContext.branch_id] }
      ] } },
  ],
  cubes: [{ join_path: BankDepositsBase, includes: [
  "deposit_count",
  "total_balance",
  "deposit_id",
  "customer_id",
  "customer_name",
  "branch_id",
  "branch_name",
  "representative_id",
  "representative_name",
  "manager_id",
  "manager_name",
  "snapshot_date",
  "currency"
] }],
});

cube('BankLoansBase', {
  public: false,
  sql: `SELECT f.loan_id, f.balance, f.snapshot_date, f.currency,
  c.customer_id, c.customer_name, c.branch_id,
  c.representative_id, r.representative_name, r.manager_id,
  m.manager_name, m.branch_name
FROM lake.lab_preview.loans f
JOIN lake.lab_preview.customers c ON c.customer_id = f.customer_id
  AND c.snapshot_date = f.snapshot_date AND c.currency = f.currency
JOIN lake.lab_preview.representatives r
  ON r.representative_id = c.representative_id AND r.branch_id = c.branch_id
JOIN lake.lab_preview.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = c.branch_id`,
  title: "מגש הלוואות",
  description: "הלוואה אחת בתאריך החתך 2026-12-15, במטבע ILS; יתרות אינן מצטברות לאורך זמן.",
  measures: {
  "loan_count": {
    "title": "מספר הלוואות",
    "type": "count"
  },
  "total_balance": {
    "title": "סך יתרה בשקלים",
    "sql": "balance",
    "type": "sum"
  }
},
  dimensions: {
  "loan_id": {
    "sql": "loan_id",
    "type": "string",
    "title": "מזהה הלוואה",
    "primaryKey": true,
    "public": true
  },
  "customer_id": {
    "sql": "customer_id",
    "type": "string",
    "title": "מזהה לקוח"
  },
  "customer_name": {
    "sql": "customer_name",
    "type": "string",
    "title": "שם לקוח"
  },
  "branch_id": {
    "sql": "branch_id",
    "type": "string",
    "title": "מזהה סניף"
  },
  "branch_name": {
    "sql": "branch_name",
    "type": "string",
    "title": "שם סניף"
  },
  "representative_id": {
    "sql": "representative_id",
    "type": "string",
    "title": "מזהה נציג"
  },
  "representative_name": {
    "sql": "representative_name",
    "type": "string",
    "title": "שם נציג"
  },
  "manager_id": {
    "sql": "manager_id",
    "type": "string",
    "title": "מזהה מנהל"
  },
  "manager_name": {
    "sql": "manager_name",
    "type": "string",
    "title": "שם מנהל"
  },
  "snapshot_date": {
    "sql": "snapshot_date",
    "type": "time",
    "title": "תאריך חתך"
  },
  "currency": {
    "sql": "currency",
    "type": "string",
    "title": "מטבע"
  }
},
});

view('Loans', {
  public: true,
  title: "מגש הלוואות",
  description: "הלוואה אחת בתאריך החתך 2026-12-15, במטבע ILS; יתרות אינן מצטברות לאורך זמן.",
  access_policy: [
    { group: 'demo_all', member_level: { includes: '*' },
      row_level: { allow_all: true } },
    { group: 'branch_manager', member_level: { includes: '*' },
      row_level: { filters: [
        { member: 'branch_id', operator: 'equals',
          values: [securityContext.branch_id] }
      ] } },
  ],
  cubes: [{ join_path: BankLoansBase, includes: [
  "loan_count",
  "total_balance",
  "loan_id",
  "customer_id",
  "customer_name",
  "branch_id",
  "branch_name",
  "representative_id",
  "representative_name",
  "manager_id",
  "manager_name",
  "snapshot_date",
  "currency"
] }],
});

cube('BankServiceBase', {
  public: false,
  sql: `SELECT e.event_id, e.ticket_id, e.event_time_ms, e.status, e.priority,
  c.customer_id, c.customer_name, c.branch_id,
  c.representative_id, r.representative_name, r.manager_id,
  m.manager_name, m.branch_name
FROM lake.lab_preview.service_events e
JOIN lake.lab_preview.customers c ON c.customer_id = e.customer_id
  AND c.representative_id = e.representative_id
JOIN lake.lab_preview.representatives r
  ON r.representative_id = c.representative_id AND r.branch_id = c.branch_id
JOIN lake.lab_preview.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = c.branch_id`,
  title: "מגש שירות",
  description: "אירוע שירות תקין אחד; מספר פניות ייחודיות הוא COUNT DISTINCT. סטטוס ועדיפות בעת האירוע, לא בהכרח המצב הנוכחי.",
  measures: {
  "event_count": {
    "title": "מספר אירועי שירות",
    "type": "count",
    "description": "אירוע שירות תקין אחד; מספר פניות ייחודיות הוא COUNT DISTINCT. סטטוס ועדיפות בעת האירוע, לא בהכרח המצב הנוכחי."
  },
  "ticket_count": {
    "title": "מספר פניות ייחודיות",
    "sql": "ticket_id",
    "type": "countDistinct",
    "description": "אירוע שירות תקין אחד; מספר פניות ייחודיות הוא COUNT DISTINCT. סטטוס ועדיפות בעת האירוע, לא בהכרח המצב הנוכחי."
  }
},
  dimensions: {
  "event_id": {
    "sql": "event_id",
    "type": "string",
    "title": "מזהה אירוע",
    "primaryKey": true,
    "public": true
  },
  "ticket_id": {
    "sql": "ticket_id",
    "type": "string",
    "title": "מזהה פנייה"
  },
  "event_time_ms": {
    "sql": "event_time_ms",
    "type": "number",
    "title": "זמן אירוע במילישניות UTC"
  },
  "status": {
    "sql": "status",
    "type": "string",
    "title": "סטטוס בעת האירוע"
  },
  "priority": {
    "sql": "priority",
    "type": "string",
    "title": "עדיפות בעת האירוע"
  },
  "customer_id": {
    "sql": "customer_id",
    "type": "string",
    "title": "מזהה לקוח"
  },
  "customer_name": {
    "sql": "customer_name",
    "type": "string",
    "title": "שם לקוח"
  },
  "branch_id": {
    "sql": "branch_id",
    "type": "string",
    "title": "מזהה סניף"
  },
  "branch_name": {
    "sql": "branch_name",
    "type": "string",
    "title": "שם סניף"
  },
  "representative_id": {
    "sql": "representative_id",
    "type": "string",
    "title": "מזהה נציג"
  },
  "representative_name": {
    "sql": "representative_name",
    "type": "string",
    "title": "שם נציג"
  },
  "manager_id": {
    "sql": "manager_id",
    "type": "string",
    "title": "מזהה מנהל"
  },
  "manager_name": {
    "sql": "manager_name",
    "type": "string",
    "title": "שם מנהל"
  }
},
});

view('Service', {
  public: true,
  title: "מגש שירות",
  description: "אירוע שירות תקין אחד; מספר פניות ייחודיות הוא COUNT DISTINCT. סטטוס ועדיפות בעת האירוע, לא בהכרח המצב הנוכחי.",
  access_policy: [
    { group: 'demo_all', member_level: { includes: '*' },
      row_level: { allow_all: true } },
    { group: 'branch_manager', member_level: { includes: '*' },
      row_level: { filters: [
        { member: 'branch_id', operator: 'equals',
          values: [securityContext.branch_id] }
      ] } },
  ],
  cubes: [{ join_path: BankServiceBase, includes: [
  "event_count",
  "ticket_count",
  "event_id",
  "ticket_id",
  "event_time_ms",
  "status",
  "priority",
  "customer_id",
  "customer_name",
  "branch_id",
  "branch_name",
  "representative_id",
  "representative_name",
  "manager_id",
  "manager_name"
] }],
});

cube('BankCustomer360Base', {
  public: false,
  sql: `SELECT c.customer_id, c.customer_name, c.branch_id,
  c.representative_id, r.representative_name, r.manager_id,
  m.manager_name, m.branch_name, c.snapshot_date, c.currency,
  COALESCE(d.total_deposits, 0) AS total_deposits,
  COALESCE(l.total_loans, 0) AS total_loans,
  COALESCE(s.service_event_count, 0) AS service_event_count,
  COALESCE(s.service_ticket_count, 0) AS service_ticket_count
FROM lake.lab_preview.customers c
JOIN lake.lab_preview.representatives r
  ON r.representative_id = c.representative_id AND r.branch_id = c.branch_id
JOIN lake.lab_preview.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = c.branch_id
LEFT JOIN (
  SELECT customer_id, snapshot_date, currency, SUM(balance) AS total_deposits
  FROM lake.lab_preview.deposits GROUP BY customer_id, snapshot_date, currency
) d ON d.customer_id = c.customer_id
  AND d.snapshot_date = c.snapshot_date AND d.currency = c.currency
LEFT JOIN (
  SELECT customer_id, snapshot_date, currency, SUM(balance) AS total_loans
  FROM lake.lab_preview.loans GROUP BY customer_id, snapshot_date, currency
) l ON l.customer_id = c.customer_id
  AND l.snapshot_date = c.snapshot_date AND l.currency = c.currency
LEFT JOIN (
  SELECT customer_id, COUNT(*) AS service_event_count,
    COUNT(DISTINCT ticket_id) AS service_ticket_count
  FROM lake.lab_preview.service_events GROUP BY customer_id
) s ON s.customer_id = c.customer_id`,
  title: "מגש לקוח 360",
  description: "לקוח אחד: כל טבלת עובדות סוכמה בנפרד לפני החיבור. יתרות בתאריך החתך ובמטבע ILS; שירות הוא היסטוריית כל האירועים בדוגמה.",
  measures: {
  "customer_count": {
    "title": "מספר לקוחות",
    "type": "count"
  },
  "total_deposits": {
    "title": "סך יתרות פיקדונות בשקלים",
    "sql": "total_deposits",
    "type": "sum"
  },
  "total_loans": {
    "title": "סך יתרות הלוואות בשקלים",
    "sql": "total_loans",
    "type": "sum"
  },
  "service_event_count": {
    "title": "מספר אירועי שירות",
    "sql": "service_event_count",
    "type": "sum",
    "description": "אירוע שירות תקין אחד; מספר פניות ייחודיות הוא COUNT DISTINCT. סטטוס ועדיפות בעת האירוע, לא בהכרח המצב הנוכחי."
  },
  "service_ticket_count": {
    "title": "מספר פניות ייחודיות",
    "sql": "service_ticket_count",
    "type": "sum",
    "description": "אירוע שירות תקין אחד; מספר פניות ייחודיות הוא COUNT DISTINCT. סטטוס ועדיפות בעת האירוע, לא בהכרח המצב הנוכחי."
  }
},
  dimensions: {
  "customer_id": {
    "sql": "customer_id",
    "type": "string",
    "title": "מזהה לקוח",
    "primaryKey": true,
    "public": true
  },
  "customer_name": {
    "sql": "customer_name",
    "type": "string",
    "title": "שם לקוח"
  },
  "branch_id": {
    "sql": "branch_id",
    "type": "string",
    "title": "מזהה סניף"
  },
  "branch_name": {
    "sql": "branch_name",
    "type": "string",
    "title": "שם סניף"
  },
  "representative_id": {
    "sql": "representative_id",
    "type": "string",
    "title": "מזהה נציג"
  },
  "representative_name": {
    "sql": "representative_name",
    "type": "string",
    "title": "שם נציג"
  },
  "manager_id": {
    "sql": "manager_id",
    "type": "string",
    "title": "מזהה מנהל"
  },
  "manager_name": {
    "sql": "manager_name",
    "type": "string",
    "title": "שם מנהל"
  },
  "snapshot_date": {
    "sql": "snapshot_date",
    "type": "time",
    "title": "תאריך חתך"
  },
  "currency": {
    "sql": "currency",
    "type": "string",
    "title": "מטבע"
  }
},
});

view('Customer360', {
  public: true,
  title: "מגש לקוח 360",
  description: "לקוח אחד: כל טבלת עובדות סוכמה בנפרד לפני החיבור. יתרות בתאריך החתך ובמטבע ILS; שירות הוא היסטוריית כל האירועים בדוגמה.",
  access_policy: [
    { group: 'demo_all', member_level: { includes: '*' },
      row_level: { allow_all: true } },
    { group: 'branch_manager', member_level: { includes: '*' },
      row_level: { filters: [
        { member: 'branch_id', operator: 'equals',
          values: [securityContext.branch_id] }
      ] } },
  ],
  cubes: [{ join_path: BankCustomer360Base, includes: [
  "customer_count",
  "total_deposits",
  "total_loans",
  "service_event_count",
  "service_ticket_count",
  "customer_id",
  "customer_name",
  "branch_id",
  "branch_name",
  "representative_id",
  "representative_name",
  "manager_id",
  "manager_name",
  "snapshot_date",
  "currency"
] }],
});

cube('BankRepresentativesBase', {
  public: false,
  sql: `SELECT r.representative_id, r.representative_name,
  r.manager_id, r.branch_id, m.manager_name, m.branch_name
FROM lake.lab_preview.representatives r
JOIN lake.lab_preview.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = r.branch_id`,
  title: "נציגי שירות",
  description: "נציג אחד הכפוף למנהל סניף אחד.",
  measures: {
  "representative_count": {
    "title": "מספר נציגים",
    "type": "count"
  }
},
  dimensions: {
  "representative_id": {
    "sql": "representative_id",
    "type": "string",
    "title": "מזהה נציג",
    "primaryKey": true,
    "public": true
  },
  "representative_name": {
    "sql": "representative_name",
    "type": "string",
    "title": "שם נציג"
  },
  "manager_id": {
    "sql": "manager_id",
    "type": "string",
    "title": "מזהה מנהל"
  },
  "manager_name": {
    "sql": "manager_name",
    "type": "string",
    "title": "שם מנהל"
  },
  "branch_id": {
    "sql": "branch_id",
    "type": "string",
    "title": "מזהה סניף"
  },
  "branch_name": {
    "sql": "branch_name",
    "type": "string",
    "title": "שם סניף"
  }
},
});

view('Representatives', {
  public: true,
  title: "נציגי שירות",
  description: "נציג אחד הכפוף למנהל סניף אחד.",
  access_policy: [
    { group: 'demo_all', member_level: { includes: '*' },
      row_level: { allow_all: true } },
    { group: 'branch_manager', member_level: { includes: '*' },
      row_level: { filters: [
        { member: 'branch_id', operator: 'equals',
          values: [securityContext.branch_id] }
      ] } },
  ],
  cubes: [{ join_path: BankRepresentativesBase, includes: [
  "representative_count",
  "representative_id",
  "representative_name",
  "manager_id",
  "manager_name",
  "branch_id",
  "branch_name"
] }],
});

cube('BankBranchManagersBase', {
  public: false,
  sql: `SELECT manager_id, manager_name, branch_id, branch_name FROM lake.lab_preview.branch_managers`,
  title: "מנהלי סניפים",
  description: "מנהל סניף אחד לכל סניף סינתטי.",
  measures: {
  "manager_count": {
    "title": "מספר מנהלים",
    "type": "count"
  }
},
  dimensions: {
  "manager_id": {
    "sql": "manager_id",
    "type": "string",
    "title": "מזהה מנהל",
    "primaryKey": true,
    "public": true
  },
  "manager_name": {
    "sql": "manager_name",
    "type": "string",
    "title": "שם מנהל"
  },
  "branch_id": {
    "sql": "branch_id",
    "type": "string",
    "title": "מזהה סניף"
  },
  "branch_name": {
    "sql": "branch_name",
    "type": "string",
    "title": "שם סניף"
  }
},
});

view('BranchManagers', {
  public: true,
  title: "מנהלי סניפים",
  description: "מנהל סניף אחד לכל סניף סינתטי.",
  access_policy: [
    { group: 'demo_all', member_level: { includes: '*' },
      row_level: { allow_all: true } },
    { group: 'branch_manager', member_level: { includes: '*' },
      row_level: { filters: [
        { member: 'branch_id', operator: 'equals',
          values: [securityContext.branch_id] }
      ] } },
  ],
  cubes: [{ join_path: BankBranchManagersBase, includes: [
  "manager_count",
  "manager_id",
  "manager_name",
  "branch_id",
  "branch_name"
] }],
});
