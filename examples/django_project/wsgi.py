"""WSGI entry point: ``examples.django_project.wsgi:application``.

    python -m keel run examples.django_project.wsgi:application --port 8761

``get_wsgi_application()`` calls ``django.setup()`` and returns the handler,
which is a two-argument callable - keel detects it as WSGI on its own.
"""

from __future__ import annotations

import os

from django.core.wsgi import get_wsgi_application

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "examples.django_project.settings")

application = get_wsgi_application()
