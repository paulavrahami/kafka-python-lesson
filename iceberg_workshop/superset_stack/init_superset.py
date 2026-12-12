"""Idempotently create the deliberately public local lab account."""
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    manager = app.appbuilder.sm
    username = os.environ["SUPERSET_LAB_ADMIN_USER"]
    if manager.find_user(username=username) is None:
        user = manager.add_user(
            username=username,
            first_name="Classroom",
            last_name="Admin",
            email="classroom@example.invalid",
            role=manager.find_role("Admin"),
            password=os.environ["SUPERSET_LAB_ADMIN_PASSWORD"],
        )
        if user is None:
            raise RuntimeError("Could not create the local classroom user")
print("Local classroom account is ready; no credential was printed.")
