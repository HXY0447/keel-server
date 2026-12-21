"""Optional CPython HTTP/1.1 extension for setuptools."""

import sys

from setuptools import Extension, setup

extensions = []
if sys.implementation.name == "cpython":
    extensions.append(
        Extension(
            "keel.protocol.cpp._native",
            sources=["keel/protocol/cpp/http11.cpp"],
            depends=[
                "keel/protocol/cpp/binding.hpp",
                "keel/protocol/cpp/http11.hpp",
                "keel/protocol/cpp/http11_api.hpp",
            ],
            language="c++",
            extra_compile_args=["/std:c++20" if sys.platform == "win32" else "-std=c++20"],
            optional=True,
        )
    )

setup(ext_modules=extensions)
