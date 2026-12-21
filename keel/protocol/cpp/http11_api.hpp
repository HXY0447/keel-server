#pragma once

#include <Python.h>
#include "./http11.hpp"

namespace py {

inline constexpr char http11_api_name[] = "keel.protocol.cpp._native._C_API";

struct Http11Api {
    const http11::Parser* (*get_parser)(PyObject*);
};

} // namespace py
