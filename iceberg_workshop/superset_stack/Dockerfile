FROM apache/superset:6.1.0@sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88

USER root
# The official 6.1.0 lean image deliberately omits database drivers.
# Install into Superset's existing environment, not system Python.
RUN . /app/.venv/bin/activate && uv pip install --no-cache psycopg2-binary==2.9.10
COPY --chown=superset:superset superset_config.py /app/pythonpath/superset_config.py
COPY --chown=superset:superset init_superset.py /app/workshop/init_superset.py
COPY --chown=superset:superset sql_probe.py /app/workshop/sql_probe.py
USER superset
