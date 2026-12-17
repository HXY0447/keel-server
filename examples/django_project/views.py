"""Views that cover the interesting parts of the WSGI round trip."""

from __future__ import annotations

import os

from django.http import (
    HttpRequest,
    HttpResponse,
    HttpResponseForbidden,
    JsonResponse,
    StreamingHttpResponse,
)


def index(request: HttpRequest) -> HttpResponse:
    return HttpResponse(f"django on keel (pid={os.getpid()})")


def json_route(request: HttpRequest) -> JsonResponse:
    return JsonResponse(
        {
            "framework": "django",
            "pid": os.getpid(),
            "path": request.path,
            "query": request.GET.dict(),
            "method": request.method,
        }
    )


def echo(request: HttpRequest) -> HttpResponse:
    """Raw body: Django reads ``wsgi.input`` through ``request.body``."""
    return HttpResponse(request.body, content_type="application/octet-stream")


def echo_form(request: HttpRequest) -> JsonResponse:
    """Form-encoded body: exercises the urlencoded parser on ``wsgi.input``."""
    return JsonResponse({"form": request.POST.dict(), "field": request.POST.get("name", "")})


def stream(request: HttpRequest) -> StreamingHttpResponse:
    def chunks():
        for index in range(8):
            yield f"chunk-{index}\n"

    return StreamingHttpResponse(chunks(), content_type="text/plain")


def headers(request: HttpRequest) -> JsonResponse:
    return JsonResponse(
        {
            "x_test": request.headers.get("X-Test", ""),
            "script_name": request.META.get("SCRIPT_NAME", ""),
            "path_info": request.META.get("PATH_INFO", ""),
        }
    )


def forbidden(request: HttpRequest) -> HttpResponse:
    return HttpResponseForbidden("nope")
