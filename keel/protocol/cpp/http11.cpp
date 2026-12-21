#include "binding.hpp"
#include "http11_api.hpp"

namespace {
namespace http = http11;

using py::Guard;
using py::Ref;
using py::View;
using py::parse_enum;

enum Type { Mode, State, Framing, Error, Result, Field, Head, Limits, Count };
using Module = py::Module<Count>;
using Parser = py::Object<http::Parser, http::Mode>;

Parser* parser(PyObject* self) { return Parser::get(self); }

PyObject* create(PyTypeObject* type, PyObject* args, PyObject* kwargs) {
    static const char* names[] = {"mode", "limits", nullptr};
    PyObject *mode_arg = nullptr, *limits_arg = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "|O$O:Parser", const_cast<char**>(names),
                                     &mode_arg, &limits_arg)) return nullptr;
    const auto* m = Module::from(type);
    auto mode = http::Mode::Request;
    if (mode_arg && !parse_enum(m->types[Mode], mode_arg, mode)) return nullptr;
    http::Limits limits;
    if (limits_arg == Py_None) limits_arg = m->defaults;
    if (!py::read_limits(m->types[Limits], limits_arg, limits.max_head_bytes, limits.max_url_bytes,
                         limits.max_headers, limits.max_field_bytes, limits.max_body_bytes,
                         limits.max_chunk_line_bytes, limits.max_chunk_overhead_bytes,
                         limits.max_trailer_bytes, limits.max_trailers)) return nullptr;
    return Parser::create(type, limits_arg, mode, limits, mode);
}

// The WebSocket extension asks the owning module to check the type. No
// Python object layout or borrowed parser pointer is published to Python.
const http::Parser* checked_parser(PyObject* value) {
    if (Py_TYPE(value)->tp_new != create) {
        PyErr_SetString(PyExc_TypeError, "expected an http11.Parser");
        return nullptr;
    }
    return &parser(value)->native;
}

PyObject* result(PyObject* self, http::Result r) {
    return Module::from(Py_TYPE(self))->result(Result, State, r);
}

PyObject* feed(PyObject* self, PyObject* data) {
    auto* p = parser(self);
    Guard guard(p);
    if (!guard) return nullptr;
    py::Input input;
    if (!input.acquire(data)) return nullptr;
    const auto r = p->native.feed(input.data);
    p->chunk.borrow(input, data, p->native.body());
    return result(self, r);
}

PyObject* finish(PyObject* self, PyObject*) {
    auto* p = parser(self);
    Guard guard(p);
    if (!guard) return nullptr;
    const auto r = p->native.finish();
    Py_CLEAR(p->chunk.source);
    return result(self, r);
}

PyObject* reset(PyObject* self, PyObject* args, PyObject* kwargs) {
    static const char* names[] = {"mode", nullptr};
    auto* p = parser(self);
    Guard guard(p);
    if (!guard) return nullptr;
    PyObject* value = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "|O:reset", const_cast<char**>(names), &value))
        return nullptr;
    if (value != Py_None && !parse_enum(Module::from(Py_TYPE(self))->types[Mode], value, p->context))
        return nullptr;
    p->native.reset(p->context);
    Py_CLEAR(p->chunk.source);
    Py_RETURN_NONE;
}

PyObject* reset_and_release(PyObject* self, PyObject*) {
    auto* p = parser(self);
    Guard guard(p);
    if (!guard) return nullptr;
    p->native.reset_and_release();
    Py_CLEAR(p->chunk.source);
    Py_RETURN_NONE;
}

PyObject* body(PyObject* self, void*) {
    auto* p = parser(self);
    Guard guard(p);
    if (!guard) return nullptr;
    return p->chunk.get();
}

PyObject* head(PyObject* self, void*) {
    auto* p = parser(self);
    Guard guard(p);
    if (!guard) return nullptr;
    const auto& h = p->native.head();
    if (h.version.empty()) Py_RETURN_NONE;
    const auto* m = Module::from(Py_TYPE(self));
    Ref length(h.content_length ? PyLong_FromUnsignedLongLong(*h.content_length) : Py_NewRef(Py_None));
    if (!length) return nullptr;
    // The unused request or response fields are empty byte strings.
    const auto data = [](View v) { return v.empty() ? "" : v.data(); };
    const auto size = [](View v) { return static_cast<Py_ssize_t>(v.size()); };
    return PyObject_CallFunction(m->types[Head], "y#y#y#y#Iy#OOOO",
        data(h.version), size(h.version), data(h.method), size(h.method),
        data(h.url), size(h.url), data(h.authority), size(h.authority), h.status,
        data(h.reason), size(h.reason), length.get(), m->member(Framing, h.framing),
        h.keep_alive ? Py_True : Py_False, h.has_body ? Py_True : Py_False);
}

template<bool trailers>
PyObject* fields(PyObject* self, void*) {
    auto* p = parser(self);
    Guard guard(p);
    if (!guard) return nullptr;
    const auto values = trailers ? p->native.trailers() : p->native.headers();
    Ref items(PyTuple_New(static_cast<Py_ssize_t>(values.size())));
    if (!items) return nullptr;
    auto* type = Module::from(Py_TYPE(self))->types[Field];
    Py_ssize_t i = 0;
    for (auto [name, value] : values) {
        auto* field = PyObject_CallFunction(type, "y#y#", name.data(), static_cast<Py_ssize_t>(name.size()),
                                            value.data(), static_cast<Py_ssize_t>(value.size()));
        if (!field) return nullptr;
        PyTuple_SET_ITEM(items.get(), i++, field);
    }
    return items.release();
}

template<bool trailers>
PyObject* lookup(PyObject* self, PyObject* key) {
    Ref encoded;
    if (PyUnicode_Check(key)) {
        encoded.reset(PyUnicode_AsASCIIString(key));
        if (!encoded) return nullptr;
        key = encoded.get();
    }
    if (!PyBytes_Check(key)) {
        PyErr_SetString(PyExc_TypeError, "field name must be bytes or an ASCII string");
        return nullptr;
    }
    const View name(PyBytes_AS_STRING(key), static_cast<std::size_t>(PyBytes_GET_SIZE(key)));
    const auto& native = parser(self)->native;
    const auto value = trailers ? native.trailer(name) : native.header(name);
    if (!value) Py_RETURN_NONE;
    return PyBytes_FromStringAndSize(value->data(), static_cast<Py_ssize_t>(value->size()));
}

PyObject* mode(PyObject* self, void*) {
    return Py_NewRef(Module::from(Py_TYPE(self))->member(Mode, parser(self)->context));
}

PyObject* body_bytes(PyObject* self, void*) {
    return PyLong_FromUnsignedLongLong(parser(self)->native.body_bytes());
}

PyObject* error(PyObject* self, void*) {
    return Py_NewRef(Module::from(Py_TYPE(self))->member(Error, parser(self)->native.error()));
}

PyObject* error_message(PyObject* self, PyObject* value) {
    const auto* m = Module::get(self);
    http::Error code;
    if (!parse_enum(m->types[Error], value, code)) return nullptr;
    return py::text(http::error_message(code));
}

PyMethodDef methods[] = {
    {"feed", feed, METH_O, "Parse one event from a contiguous byte buffer."},
    {"finish", finish, METH_NOARGS, "Signal transport EOF and return a Result."},
    {"reset", py::keywords(reset),
     METH_VARARGS | METH_KEYWORDS, "Start another message, optionally changing mode."},
    {"reset_and_release", reset_and_release, METH_NOARGS, "Reset and release metadata capacity."},
    {"header", lookup<false>, METH_O, "Return the first matching field value, or None."},
    {"trailer", lookup<true>, METH_O, "Return the first matching trailer value, or None."},
    {}
};

PyGetSetDef properties[] = {
    {"mode", mode, nullptr, "Current parsing mode.", nullptr},
    {"limits", Parser::get_limits, nullptr, "Configured parsing limits.", nullptr},
    {"head", head, nullptr, "Validated head, or None.", nullptr},
    {"headers", fields<false>, nullptr, "Ordered header fields.", nullptr},
    {"trailers", fields<true>, nullptr, "Ordered trailer fields.", nullptr},
    {"body", body, nullptr, "Read-only view of the current body chunk.", nullptr},
    {"body_bytes", body_bytes, nullptr, "Total payload bytes delivered.", nullptr},
    {"error", error, nullptr, "Current parser error.", nullptr},
    {}
};

PyType_Slot slots[] = {
    {Py_tp_doc, const_cast<char*>("Parser(mode=Mode.REQUEST, *, limits=None)\n\n"
                                  "Incremental HTTP/1.1 request or response parser.")},
    {Py_tp_new, reinterpret_cast<void*>(create)},
    {Py_tp_traverse, reinterpret_cast<void*>(Parser::traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(Parser::clear)},
    {Py_tp_dealloc, reinterpret_cast<void*>(Parser::destroy)},
    {Py_tp_methods, methods},
    {Py_tp_getset, properties},
    {}
};

PyType_Spec spec = {
    "keel.protocol.cpp.Parser", sizeof(Parser), 0,
    Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_IMMUTABLETYPE, slots
};

int execute(PyObject* self) {
    auto* m = Module::get(self);
    constexpr const char* names[] = {
        "Mode", "State", "Framing", "Error", "Result", "Field", "Head", "Limits"
    };
    constexpr int last[] = {
        int(http::Mode::ResponseToConnect), int(http::State::Error),
        int(http::Framing::Tunnel), int(http::Error::TooManyTrailers)
    };
    if (!m->load("keel.protocol.cpp._types", names, last, Limits)) return -1;
    static py::Http11Api api{checked_parser};
    Ref capsule(PyCapsule_New(&api, py::http11_api_name, nullptr));
    if (!capsule || PyModule_AddObjectRef(self, "_C_API", capsule.get()) < 0) return -1;
    Ref type(PyType_FromModuleAndSpec(self, &spec, nullptr));
    if (!type) return -1;
    return PyModule_AddObjectRef(self, "Parser", type.get());
}

PyMethodDef functions[] = {
    {"error_message", error_message, METH_O, "Return the diagnostic string for an Error."},
    {}
};

PyModuleDef_Slot module_slots[] = {
    {Py_mod_exec, reinterpret_cast<void*>(execute)},
#if PY_VERSION_HEX >= 0x030c0000
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
    {}
};

PyModuleDef definition = {
    PyModuleDef_HEAD_INIT, "keel.protocol.cpp._native", nullptr, sizeof(Module),
    functions, module_slots, Module::traverse, Module::clear, Module::free
};
} // namespace

PyMODINIT_FUNC PyInit__native() {
    return PyModuleDef_Init(&definition);
}
