"""Local classroom settings, with real auth and fresh Cube SQL sessions."""
import os

from sqlalchemy import event
from sqlalchemy.engine import Engine

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/workshop.db"
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False  # This isolated lab is served on loopback HTTP.
SESSION_COOKIE_SECURE = False
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
FEATURE_FLAGS = {"GLOBAL_ASYNC_QUERIES": False, "ENABLE_TEMPLATE_PROCESSING": False}
SQLLAB_TIMEOUT = 180
SUPERSET_WEBSERVER_TIMEOUT = 180
ROW_LIMIT = 1000
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
FILTER_STATE_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 3600}
EXPLORE_FORM_DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 3600}


@event.listens_for(Engine, "connect")
def fresh_cube_sql_session(connection, _record):
    """A chart refresh must reach the source even when Cube's cache is warm.

    The SQLite metadata connection is unaffected. This is executed for each
    psycopg2 connection to the dedicated Cube hostname, including pooled ones
    when first created. The session setting survives later pool checkouts.
    """
    if not type(connection).__module__.startswith("psycopg2"):
        return
    if connection.get_dsn_parameters().get("host") != "cube-superset":
        return
    previous = connection.autocommit
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute("SET cube_cache = 'no-cache'")
    finally:
        connection.autocommit = previous
