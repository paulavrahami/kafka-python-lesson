"""Run inside the Superset image to verify the actual PostgreSQL connection."""
import json
import os
import sys

import psycopg2
from psycopg2.extras import RealDictCursor


def connect(password):
    return psycopg2.connect(
        host="cube-superset", port=15432, dbname="cube",
        user=os.environ["CUBEJS_SQL_USER"], password=password,
        connect_timeout=15, sslmode="disable",
    )


def main():
    # A failed connection is counted as authentication evidence only when the
    # server specifically rejects credentials, never on DNS/timeout/refusal.
    try:
        invalid = connect("definitely-invalid-classroom-password")
    except psycopg2.OperationalError as exc:
        message = str(exc).lower()
        if not any(word in message for word in ("password", "authentication", "authenticate", "invalid credentials")):
            raise RuntimeError("SQL negative-auth probe failed without credential rejection") from exc
    else:
        invalid.close()
        raise RuntimeError("Cube SQL API accepted an invalid password")

    with connect(os.environ["CUBEJS_SQL_PASSWORD"]) as connection:
        connection.autocommit = True
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("SET cube_cache = 'no-cache'")
            cursor.execute('SELECT MEASURE("event_count") AS event_count, '
                           'MEASURE("ticket_count") AS ticket_count FROM public."TicketEvents"')
            rows = [dict(row) for row in cursor.fetchall()]
    print(json.dumps({"status": "LIVE_SQL_AUTH_AND_QUERY_VERIFIED", "invalid_password_rejected": True,
                      "cache_policy": "no-cache", "rows": rows}, ensure_ascii=False))


if __name__ == "__main__":
    main()
