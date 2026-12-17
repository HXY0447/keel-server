"""URLconf for the example project."""

from __future__ import annotations

from django.urls import path

from examples.django_project import views

urlpatterns = [
    path("", views.index),
    path("json", views.json_route),
    path("echo", views.echo),
    path("echo-form", views.echo_form),
    path("stream", views.stream),
    path("headers", views.headers),
    path("forbidden", views.forbidden),
]
