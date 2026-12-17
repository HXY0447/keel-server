"""Smallest settings module that can serve requests.

No database, no apps, no middleware: the point of this example is the WSGI
contract between Django and keel, not Django's feature set.
"""

from __future__ import annotations

import os

SECRET_KEY = "keel-example-not-a-secret"
DEBUG = False
ALLOWED_HOSTS = ["*"]

INSTALLED_APPS: list[str] = []
MIDDLEWARE: list[str] = []
ROOT_URLCONF = "examples.django_project.urls"
TEMPLATES: list[dict] = []

# Django imports the database layer lazily, so an empty dict is fine and keeps
# the example free of a sqlite file on disk.
DATABASES: dict = {}

USE_TZ = True
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
APPEND_SLASH = False

# Do not let Django install its own logging configuration over keel's.
LOGGING_CONFIG = None
