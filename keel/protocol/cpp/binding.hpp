#pragma once

#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace py {
using View = std::string_view;

struct Decref {
    void operator()(PyObject* object) const noexcept { Py_DECREF(object); }
};
using Ref = std::unique_ptr<PyObject, Decref>;

inline PyObject* bytes(View value) {
    return PyBytes_FromStringAndSize(value.data(), static_cast<Py_ssize_t>(value.size()));
}

inline PyObject* text(View value) {
    return PyUnicode_FromStringAndSize(value.data(), static_cast<Py_ssize_t>(value.size()));
}

// Protocol text accepts bytes (wire octets) or a UTF-8 encoded Python str.
// Keep the Python object alive while using the returned view.
inline bool wire(PyObject* value, View& out) {
    if (PyBytes_Check(value)) {
        out = {PyBytes_AS_STRING(value), static_cast<std::size_t>(PyBytes_GET_SIZE(value))};
        return true;
    }
    if (!PyUnicode_Check(value)) {
        PyErr_SetString(PyExc_TypeError, "expected bytes or str");
        return false;
    }
    Py_ssize_t size;
    const char* data = PyUnicode_AsUTF8AndSize(value, &size);
    if (!data) return false;
    out = {data, static_cast<std::size_t>(size)};
    return true;
}

inline bool boolean(PyObject* value, bool& out) {
    if (!PyBool_Check(value)) {
        PyErr_SetString(PyExc_TypeError, "expected bool");
        return false;
    }
    out = value == Py_True;
    return true;
}

inline PyCFunction keywords(PyCFunctionWithKeywords function) {
    return reinterpret_cast<PyCFunction>(reinterpret_cast<void(*)()>(function));
}

// Translate all C++ exceptions at the Python boundary.
inline PyObject* exception() noexcept {
    try {
        throw;
    } catch (const std::bad_alloc&) {
        return PyErr_NoMemory();
    } catch (const std::invalid_argument& e) {
        PyErr_SetString(PyExc_ValueError, e.what());
    } catch (const std::length_error& e) {
        PyErr_SetString(PyExc_OverflowError, e.what());
    } catch (const std::exception& e) {
        PyErr_SetString(PyExc_RuntimeError, e.what());
    } catch (...) {
        PyErr_SetString(PyExc_RuntimeError, "unknown native exception");
    }
    return nullptr;
}

template<class Enum>
bool parse_enum(PyObject* members, PyObject* value, Enum& out) {
    if (Py_TYPE(value) != Py_TYPE(PyTuple_GET_ITEM(members, 0))) {
        PyErr_Format(PyExc_TypeError, "expected %s", Py_TYPE(PyTuple_GET_ITEM(members, 0))->tp_name);
        return false;
    }
    const long n = PyLong_AsLong(value);
    if (n < 0 || n >= PyTuple_GET_SIZE(members)) {
        PyErr_SetString(PyExc_ValueError, "invalid enum value");
        return false;
    }
    out = static_cast<Enum>(n);
    return true;
}

template<class UInt>
bool read_uint(PyObject* object, UInt& out) {
    if (!PyLong_CheckExact(object)) {
        PyErr_SetString(PyExc_TypeError, "expected a non-negative integer");
        return false;
    }
    const auto n = PyLong_AsUnsignedLongLong(object);
    if (PyErr_Occurred()) return false;
    if (n > (std::numeric_limits<UInt>::max)()) {
        PyErr_SetString(PyExc_OverflowError, "integer exceeds its permitted range");
        return false;
    }
    out = static_cast<UInt>(n);
    return true;
}

template<class... UInt>
bool read_limits(PyObject* type, PyObject* values, UInt&... fields) {
    if (reinterpret_cast<PyObject*>(Py_TYPE(values)) != type ||
        !PyTuple_Check(values) || PyTuple_GET_SIZE(values) != sizeof...(fields)) {
        PyErr_SetString(PyExc_TypeError, "limits must be a Limits instance");
        return false;
    }
    Py_ssize_t index = 0;
    const auto read = [&](auto& field) {
        auto* value = PyTuple_GET_ITEM(values, index);
        ++index;
        return read_uint(value, field);
    };
    return (read(fields) && ...);
}

// Keep the view independent of any memoryview the caller may release.
// Exact bytes objects require no temporary view.
struct Input {
    Ref view;
    View data;

    bool acquire(PyObject* value) {
        if (PyBytes_CheckExact(value)) {
            data = {PyBytes_AS_STRING(value), static_cast<std::size_t>(PyBytes_GET_SIZE(value))};
            return true;
        }
        view.reset(PyMemoryView_FromObject(value));
        if (!view) return false;
        auto* buf = PyMemoryView_GET_BUFFER(view.get());
        if (buf->ndim != 1 || buf->itemsize != 1 || !PyBuffer_IsContiguous(buf, 'C')) {
            PyErr_SetString(PyExc_TypeError, "expected a contiguous one-dimensional byte buffer");
            return false;
        }
        if (buf->len) data = {static_cast<const char*>(buf->buf), static_cast<std::size_t>(buf->len)};
        return true;
    }
};

// HTTP/2 can consume padding after a payload. Locate the slice by its
// address in the input buffer so the view also works for padded frames.
struct Chunk {
    PyObject* source;
    Py_ssize_t begin, end;

    void borrow(Input& input, PyObject* value, View payload) {
        if (payload.empty()) {
            Py_CLEAR(source);
            return;
        }
        begin = payload.data() - input.data.data();
        end = begin + static_cast<Py_ssize_t>(payload.size());
        PyObject* owner = input.view ? input.view.release() : Py_NewRef(value);
        Py_XSETREF(source, owner);
    }

    PyObject* get() const {
        if (!source) {
            Ref empty(PyBytes_FromStringAndSize("", 0));
            return empty ? PyMemoryView_FromObject(empty.get()) : nullptr;
        }
        Ref view(PyMemoryView_FromObject(source));
        if (!view) return nullptr;
        const auto* buf = PyMemoryView_GET_BUFFER(view.get());
        if (!buf->format || std::string_view(buf->format) != "B") {
            view.reset(PyObject_CallMethod(view.get(), "cast", "s", "B"));
            if (!view) return nullptr;
        }
        // Never return the stored view itself. The caller can release each result.
        if (begin || end != PyMemoryView_GET_BUFFER(view.get())->len) {
            view.reset(PySequence_GetSlice(view.get(), begin, end));
            if (!view) return nullptr;
        }
        if (PyMemoryView_GET_BUFFER(view.get())->readonly) return view.release();
        return PyObject_CallMethod(view.get(), "toreadonly", nullptr);
    }
};

template<class Native, class Context>
struct Object {
    PyObject_HEAD
    Native native;
    Context context;
    PyObject* limits;
    Chunk chunk;
    bool busy;

    static Object* get(PyObject* self) { return reinterpret_cast<Object*>(self); }

    template<class... Args>
    static PyObject* create(PyTypeObject* type, PyObject* values, Context context, Args... args) {
        PyObject* self = type->tp_alloc(type, 0);
        if (!self) return nullptr;
        auto* p = get(self);
        try {
            std::construct_at(&p->native, args...);
        } catch (...) {
            // The native object does not exist, so tp_dealloc cannot run.
            PyObject_GC_UnTrack(self);
            type->tp_free(self);
            Py_DECREF(type);
            return exception();
        }
        p->context = context;
        p->limits = Py_NewRef(values);
        return self;
    }

    static int traverse(PyObject* self, visitproc visit, void* arg) {
        Py_VISIT(Py_TYPE(self));
        Py_VISIT(get(self)->limits);
        Py_VISIT(get(self)->chunk.source);
        return 0;
    }

    static int clear(PyObject* self) {
        Py_CLEAR(get(self)->chunk.source);
        return 0;
    }

    static void destroy(PyObject* self) {
        PyObject_GC_UnTrack(self);
        clear(self);
        auto* p = get(self);
        Py_XDECREF(p->limits);
        std::destroy_at(&p->native);
        auto* type = Py_TYPE(self);
        type->tp_free(self);
        Py_DECREF(type);
    }

    static PyObject* get_limits(PyObject* self, void*) {
        return Py_NewRef(get(self)->limits);
    }
};

// Buffer acquisition, release and Python object allocation can run user code.
// Prevent a nested call from invalidating an in-progress operation.
struct Guard {
    bool& busy;
    bool acquired;
    explicit Guard(auto* p) : busy(p->busy), acquired(!busy) {
        if (acquired) busy = true;
        else PyErr_SetString(PyExc_RuntimeError, "reentrant parser operation");
    }
    ~Guard() { if (acquired) busy = false; }
    explicit operator bool() const { return acquired; }
};

template<std::size_t Count>
struct Module {
    PyObject* types[Count];
    PyObject* defaults;

    static Module* get(PyObject* self) {
        return static_cast<Module*>(PyModule_GetState(self));
    }

    static Module* from(PyTypeObject* type) {
        return static_cast<Module*>(PyType_GetModuleState(type));
    }

    // Contiguous enums come first, cached by value for the feed hot path.
    template<std::size_t N>
    bool load(const char* path, const char* const (&names)[Count], const int (&last)[N], int limits) {
        Ref source(PyImport_ImportModule(path));
        if (!source) return false;
        for (std::size_t i = 0; i < Count; ++i) {
            Ref type(PyObject_GetAttrString(source.get(), names[i]));
            if (!type) return false;
            if (i < N) {
                type.reset(PySequence_Tuple(type.get()));
                if (!type) return false;
                if (PyTuple_GET_SIZE(type.get()) != last[i] + 1) {
                    PyErr_Format(PyExc_ImportError, "incompatible %s.%s enum", path, names[i]);
                    return false;
                }
                for (int n = 0; n <= last[i]; ++n) {
                    if (PyLong_AsLong(PyTuple_GET_ITEM(type.get(), n)) != n) {
                        PyErr_Format(PyExc_ImportError, "invalid %s.%s value", path, names[i]);
                        return false;
                    }
                }
            }
            types[i] = type.release();
        }
        defaults = PyObject_CallNoArgs(types[limits]);
        return defaults != nullptr;
    }

    PyObject* member(int type, auto value) const {
        return PyTuple_GET_ITEM(types[type], static_cast<Py_ssize_t>(value));
    }

    PyObject* result(int result, int state, auto event) const {
        Ref consumed(PyLong_FromSize_t(event.consumed));
        if (!consumed) return nullptr;
        PyObject* args[] = {member(state, event.state), consumed.get()};
        return PyObject_Vectorcall(types[result], args, 2, nullptr);
    }

    static int traverse(PyObject* self, visitproc visit, void* arg) {
        auto* m = get(self);
        if (!m) return 0;
        Py_VISIT(m->defaults);
        for (auto* item : m->types) Py_VISIT(item);
        return 0;
    }

    static int clear(PyObject* self) {
        auto* m = get(self);
        if (!m) return 0;
        Py_CLEAR(m->defaults);
        for (auto& item : m->types) Py_CLEAR(item);
        return 0;
    }

    static void free(void* self) { clear(static_cast<PyObject*>(self)); }
};

} // namespace py
