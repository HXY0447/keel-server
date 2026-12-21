#ifndef HTTP11_HPP
#define HTTP11_HPP

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#if !defined(HTTP11_NO_SIMD) && (defined(__SSE2__) || defined(_M_X64) || \
    (defined(_M_IX86_FP) && _M_IX86_FP >= 2))
#define HTTP11_SSE2
#include <emmintrin.h>
#endif

namespace http11 {

enum class Mode { Request, Response, ResponseToHead, ResponseToConnect };
enum class State { NeedMore, HeadComplete, BodyChunk, Trailers, Complete, Error };
enum class Framing { None, ContentLength, Chunked, UntilEof, Tunnel };

enum class Error {
    None,
    StorageExhausted,
    UnexpectedEof,
    InvalidLineEnding,
    InvalidStartLine,
    InvalidMethod,
    InvalidTarget,
    UnsupportedVersion,
    InvalidStatus,
    InvalidFieldName,
    InvalidFieldValue,
    InvalidHost,
    MissingHost,
    DuplicateHost,
    InvalidContentLength,
    ConflictingFraming,
    UnsupportedTransferEncoding,
    InvalidConnection,
    InvalidChunkSize,
    InvalidChunkExtension,
    InvalidChunkTerminator,
    ForbiddenTrailer,
    HeadTooLarge,
    UrlTooLong,
    FieldTooLong,
    TooManyHeaders,
    BodyTooLarge,
    ChunkLineTooLong,
    ChunkOverheadTooLarge,
    TrailersTooLarge,
    TooManyTrailers
};

inline std::string_view error_message(Error error) noexcept {
    switch (error) {
    case Error::None: return "no error";
    case Error::StorageExhausted: return "metadata storage exhausted";
    case Error::UnexpectedEof: return "incomplete HTTP message at EOF";
    case Error::InvalidLineEnding: return "expected CRLF";
    case Error::InvalidStartLine: return "invalid start line";
    case Error::InvalidMethod: return "invalid method token";
    case Error::InvalidTarget: return "invalid request target";
    case Error::UnsupportedVersion: return "expected HTTP/1.1";
    case Error::InvalidStatus: return "invalid response status";
    case Error::InvalidFieldName: return "invalid field name or colon";
    case Error::InvalidFieldValue: return "control character in field value";
    case Error::InvalidHost: return "invalid Host";
    case Error::MissingHost: return "missing Host";
    case Error::DuplicateHost: return "multiple Host fields";
    case Error::InvalidContentLength: return "invalid Content-Length";
    case Error::ConflictingFraming: return "conflicting or repeated framing fields";
    case Error::UnsupportedTransferEncoding: return "only chunked transfer coding is supported";
    case Error::InvalidConnection: return "invalid Connection options";
    case Error::InvalidChunkSize: return "invalid or overflowing chunk size";
    case Error::InvalidChunkExtension: return "invalid chunk extension";
    case Error::InvalidChunkTerminator: return "missing CRLF after chunk data";
    case Error::ForbiddenTrailer: return "forbidden trailer field";
    case Error::HeadTooLarge: return "head byte limit exceeded";
    case Error::UrlTooLong: return "request target too long";
    case Error::FieldTooLong: return "field line too long";
    case Error::TooManyHeaders: return "too many header fields";
    case Error::BodyTooLarge: return "payload byte limit exceeded";
    case Error::ChunkLineTooLong: return "chunk size line too long";
    case Error::ChunkOverheadTooLarge: return "chunk overhead limit exceeded";
    case Error::TrailersTooLarge: return "trailer byte limit exceeded";
    case Error::TooManyTrailers: return "too many trailer fields";
    }
    return "unknown parser error";
}

struct Limits {
    // All byte limits on lines and sections include their terminating CRLF.
    std::size_t max_head_bytes = 32 * 1024;
    std::size_t max_url_bytes = 8 * 1024;
    std::size_t max_headers = 100;
    std::size_t max_field_bytes = 8 * 1024;
    std::uint64_t max_body_bytes = 64 * 1024 * 1024;
    std::size_t max_chunk_line_bytes = 1024;
    std::uint64_t max_chunk_overhead_bytes = 16 * 1024 * 1024;
    std::size_t max_trailer_bytes = 8 * 1024;
    std::size_t max_trailers = 32;
};

struct Result {
    State state;
    std::size_t consumed;
};

struct Field {
    std::string_view name;
    std::string_view value;
};

struct Head {
    std::string_view version;
    std::string_view method;
    std::string_view url;        // Raw request-target, without decoding.
    std::string_view authority;  // Effective request authority, including any port.
    unsigned status = 0;
    std::string_view reason;
    std::optional<std::uint64_t> content_length;
    Framing framing = Framing::None;
    bool keep_alive = true;
    bool has_body = false;  // At HeadComplete, false means the next feed returns Complete.
};

namespace detail {

using View = std::string_view;
constexpr auto npos = View::npos;

constexpr bool digit(char c) noexcept { return c >= '0' && c <= '9'; }
constexpr bool hex(char c) noexcept {
    return digit(c) || (c >= 'A' && c <= 'F') || (c >= 'a' && c <= 'f');
}

constexpr bool ows(char c) noexcept { return c == ' ' || c == '\t'; }

constexpr char lower(char c) noexcept {
    return c >= 'A' && c <= 'Z' ? static_cast<char>(c + ('a' - 'A')) : c;
}

constexpr bool iequal(View a, View b) noexcept {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (lower(a[i]) != lower(b[i])) return false;
    }
    return true;
}

inline View trim(View s) noexcept {
    while (!s.empty() && ows(s.front())) s.remove_prefix(1);
    while (!s.empty() && ows(s.back())) s.remove_suffix(1);
    return s;
}

inline std::optional<View> lookup(std::span<const Field> fields, View name) noexcept {
    for (auto field : fields) {
        if (iequal(field.name, name)) return field.value;
    }
    return std::nullopt;
}

// RFC 9110 tchar and RFC 3986 character classes. Percent escapes in URIs
// require two more octets and are handled outside the table.
enum CharClass : unsigned { Token = 1, RegName = 2, PathQuery = 4 };
inline constexpr auto classes = [] {
    std::array<unsigned char, 256> table{};
    for (unsigned i = 0; i < 128; ++i) {
        const char c = static_cast<char>(i);
        const bool alnum = digit(c) || (lower(c) >= 'a' && lower(c) <= 'z');
        if (alnum || View("!#$%&'*+-.^_\x60|~").find(c) != npos) table[i] |= Token;
        if (alnum || View("-._~!$&'()*+,;=").find(c) != npos) table[i] |= RegName;
        if ((table[i] & RegName) || View(":@/?").find(c) != npos) table[i] |= PathQuery;
    }
    return table;
}();

inline bool is_class(char c, CharClass kind) noexcept {
    return (classes[static_cast<unsigned char>(c)] & kind) != 0;
}

inline bool token(View s) noexcept {
    if (s.empty()) return false;
    for (char c : s) {
        if (!is_class(c, Token)) return false;
    }
    return true;
}

// Field values and reason phrases allow HTAB, SP, VCHAR and obs-text.
// Only load complete vectors. Neither input padding nor alignment is assumed.
inline bool valid_text(View s) noexcept {
#ifdef HTTP11_SSE2
    const auto ctl = _mm_set1_epi8(31);
    const auto tab = _mm_set1_epi8('\t');
    const auto del = _mm_set1_epi8(127);
    while (s.size() >= 16) {
        const auto x = _mm_loadu_si128(reinterpret_cast<const __m128i*>(s.data()));
        const auto low = _mm_cmpeq_epi8(_mm_max_epu8(x, ctl), ctl);
        const auto bad = _mm_or_si128(_mm_andnot_si128(_mm_cmpeq_epi8(x, tab), low),
                                      _mm_cmpeq_epi8(x, del));
        if (_mm_movemask_epi8(bad)) return false;
        s.remove_prefix(16);
    }
#endif
    for (char c : s) {
        if ((static_cast<unsigned char>(c) < 32 && c != '\t') || c == 127) return false;
    }
    return true;
}

inline bool valid_uri_chars(View s, CharClass kind) noexcept {
    for (std::size_t i = 0; i < s.size(); ++i) {
        if (is_class(s[i], kind)) continue;
        if (s[i] != '%' || s.size() - i < 3 || !hex(s[i + 1]) || !hex(s[i + 2]))
            return false;
        i += 2;
    }
    return true;
}

template<class UInt>
inline bool number(View s, UInt& out, int base = 10) noexcept {
    if (s.empty()) return false;
    const auto end = s.data() + s.size();
    const auto result = std::from_chars(s.data(), end, out, base);
    return result.ec == std::errc{} && result.ptr == end;
}

inline bool ipv4(View s) noexcept {
    for (int i = 0; i < 4; ++i) {
        const auto dot = s.find('.');
        if ((dot == npos) != (i == 3)) return false;
        const auto part = s.substr(0, dot);
        unsigned value;
        if ((part.size() > 1 && part.front() == '0') || !number(part, value) || value > 255)
            return false;
        if (dot != npos) s.remove_prefix(dot + 1);
    }
    return true;
}

// An IPv4 suffix occupies two of the eight IPv6 words. "::" must elide
// at least one word; it can only occur once.
inline bool ipv6_words(View s, bool allow_ipv4, unsigned& count) noexcept {
    if (s.empty()) return true;
    for (;;) {
        const auto colon = s.find(':');
        const auto part = s.substr(0, colon);
        if (part.empty() || ++count > 8) return false;
        if (allow_ipv4 && colon == npos && part.find('.') != npos) {
            ++count;
            return ipv4(part);
        }
        if (part.size() > 4 || !std::all_of(part.begin(), part.end(), hex)) return false;
        if (colon == npos) return true;
        s.remove_prefix(colon + 1);
    }
}

inline bool ip_literal(View s) noexcept {
    if (!s.empty() && lower(s.front()) == 'v') {
        const auto dot = s.find('.');
        if (dot == npos || dot < 2 || dot + 1 == s.size()) return false;
        for (char c : s.substr(1, dot - 1)) if (!hex(c)) return false;
        for (char c : s.substr(dot + 1)) if (c != ':' && !is_class(c, RegName)) return false;
        return true;
    }
    const auto gap = s.find("::");
    unsigned count = 0;
    if (gap == npos) return ipv6_words(s, true, count) && count == 8;
    return ipv6_words(s.substr(0, gap), false, count) &&
           ipv6_words(s.substr(gap + 2), true, count) && count < 8;
}

inline bool authority(View s, bool require_port = false) noexcept {
    if (s.empty()) return false;
    if (s.front() == '[') {
        const auto end = s.find(']');
        if (end == npos || !ip_literal(s.substr(1, end - 1))) return false;
        s.remove_prefix(end + 1);
    } else {
        const auto host = s.substr(0, s.find(':'));
        // Reject comma-joined authorities even though comma is a URI sub-delimiter.
        if (host.empty() || host.find(',') != npos || !valid_uri_chars(host, RegName)) return false;
        s.remove_prefix(host.size());
    }
    if (s.empty()) return !require_port;
    unsigned port;
    return s.front() == ':' && number(s.substr(1), port) && port <= 65535;
}

inline bool request_target(Head& head) noexcept {
    auto target = head.url;
    if (target.empty()) return false;
    if (head.method == "CONNECT") {
        head.authority = target;
        return authority(target, true);
    }
    if (target == "*") return head.method == "OPTIONS";
    if (target.front() != '/') {
        if (iequal(target.substr(0, 7), "http://")) target.remove_prefix(7);
        else if (iequal(target.substr(0, 8), "https://")) target.remove_prefix(8);
        else return false;
        head.authority = target.substr(0, target.find_first_of("/?"));
        if (!authority(head.authority)) return false;
        target.remove_prefix(head.authority.size());
    }
    return valid_uri_chars(target, PathQuery);
}

inline bool connection_options(View value, bool& keep_alive) noexcept {
    for (;;) {
        const auto comma = value.find(',');
        const auto option = trim(value.substr(0, comma));
        if (!token(option)) return false;
        if (iequal(option, "close")) keep_alive = false;
        if (comma == npos) return true;
        value.remove_prefix(comma + 1);
    }
}

inline bool forbidden_trailer(View name) noexcept {
    // Reject common framing, routing, control and authentication fields.
    // Keep all other trailers separate, even when a header has the same name.
    constexpr View forbidden[] = {
        "Content-Length", "Transfer-Encoding", "Host", "Trailer", "TE", "Connection",
        "Upgrade", "Keep-Alive", "Proxy-Connection", "Authorization", "Proxy-Authorization",
        "WWW-Authenticate", "Proxy-Authenticate", "Content-Encoding", "Content-Type",
        "Content-Range", "Expect", "Max-Forwards", "Cache-Control", "Cookie", "Set-Cookie"
    };
    for (auto field : forbidden) if (iequal(name, field)) return true;
    return false;
}

inline bool chunk_extensions(View s) noexcept {
    const auto skip_ws = [&] {
        while (!s.empty() && ows(s.front())) s.remove_prefix(1);
    };
    const auto read_token = [&] {
        const auto before = s.size();
        while (!s.empty() && is_class(s.front(), Token)) s.remove_prefix(1);
        return before != s.size();
    };

    // RFC 9112 section 7.1.1. BWS can precede a separator, never end a line.
    while (!s.empty()) {
        skip_ws();
        if (s.empty() || s.front() != ';') return false;
        s.remove_prefix(1);
        skip_ws();
        if (!read_token()) return false;
        if (s.empty()) return true;
        skip_ws();
        if (s.empty()) return false;
        if (s.front() != '=') continue;
        s.remove_prefix(1);
        skip_ws();
        if (s.empty()) return false;
        if (s.front() != '"') {
            if (!read_token()) return false;
            continue;
        }
        s.remove_prefix(1);
        while (!s.empty() && s.front() != '"') {
            if (s.front() == '\\') {
                s.remove_prefix(1);
                if (s.empty()) return false;
            }
            const auto c = static_cast<unsigned char>(s.front());
            if ((c < 32 && c != '\t') || c == 127) return false;
            s.remove_prefix(1);
        }
        if (s.empty()) return false;
        s.remove_prefix(1);
    }
    return true;
}

} // namespace detail

class Parser {
public:
    explicit Parser(Limits limits = {}, Mode mode = Mode::Request) noexcept
        : limits_(limits), mode_(mode) {}

    Parser(const Parser&) = delete;
    Parser& operator=(const Parser&) = delete;
    Parser(Parser&&) = delete;
    Parser& operator=(Parser&&) = delete;

    // Return one event. Re-feed the remaining input, even if empty, until
    // NeedMore, Complete or Error.
    [[nodiscard]] Result feed(std::string_view input) noexcept try {
        body_ = {};
        const auto size = input.size();
        const auto result = [&](State state) -> Result { return {state, size - input.size()}; };
        for (;;) {
            switch (phase_) {
            case Phase::Head:
                return result(read_section(input, false));
            case Phase::TrailerSection:
                return result(read_section(input, true));
            case Phase::Fixed:
            case Phase::ChunkData: {
                if (input.empty()) return result(State::NeedMore);
                const auto n = static_cast<std::size_t>(
                    (std::min<std::uint64_t>)(input.size(), remaining_));
                body_ = input.substr(0, n);
                input.remove_prefix(n);
                body_bytes_ += n;
                remaining_ -= n;
                if (!remaining_) phase_ = phase_ == Phase::Fixed ? Phase::Done : Phase::ChunkCR;
                return result(State::BodyChunk);
            }
            case Phase::UntilEof: {
                if (input.empty()) return result(State::NeedMore);
                const auto room = limits_.max_body_bytes - body_bytes_;
                if (room == 0) return result(fail(Error::BodyTooLarge));
                body_ = input.substr(0, static_cast<std::size_t>(
                    (std::min<std::uint64_t>)(input.size(), room)));
                input.remove_prefix(body_.size());
                body_bytes_ += body_.size();
                return result(State::BodyChunk);
            }
            case Phase::ChunkSize: {
                if (input.empty()) return result(State::NeedMore);
                const auto error = read_chunk_line(input);
                if (error != Error::None) return result(fail(error));
                if (phase_ == Phase::ChunkSize) return result(State::NeedMore);
                break;
            }
            case Phase::ChunkCR:
            case Phase::ChunkLF: {
                if (input.empty()) return result(State::NeedMore);
                const bool cr = phase_ == Phase::ChunkCR;
                if (input.front() != (cr ? '\r' : '\n'))
                    return result(fail(Error::InvalidChunkTerminator));
                input.remove_prefix(1);
                phase_ = cr ? Phase::ChunkLF : Phase::ChunkSize;
                break;
            }
            case Phase::Done:
                return result(State::Complete);
            case Phase::Failed:
                return result(State::Error);
            }
        }
    } catch (const std::bad_alloc&) {
        return {fail(Error::StorageExhausted), 0};
    } catch (const std::length_error&) {
        return {fail(Error::StorageExhausted), 0};
    }

    // Signal transport EOF.
    [[nodiscard]] Result finish() noexcept {
        body_ = {};
        if (phase_ == Phase::Failed) return {State::Error, 0};
        if (phase_ == Phase::UntilEof || phase_ == Phase::Done) {
            phase_ = Phase::Done;
            return {State::Complete, 0};
        }
        return {fail(Error::UnexpectedEof), 0};
    }

    // Reuse allocated capacity.
    void reset() noexcept {
        phase_ = Phase::Head;
        error_ = Error::None;
        head_ = {};
        body_ = {};
        headers_.fields.clear();
        trailers_.fields.clear();
        headers_.bytes.clear();
        trailers_.bytes.clear();
        body_bytes_ = remaining_ = chunk_overhead_ = 0;
        line_begin_ = lines_ = 0;
        method_end_ = url_end_ = detail::npos;
    }

    void reset(Mode mode) noexcept {
        mode_ = mode;
        reset();
    }

    // Drop retained metadata capacity.
    void reset_and_release() noexcept {
        reset();
        for (auto* section : {&headers_, &trailers_}) {
            std::string{}.swap(section->bytes);
            std::vector<Field>{}.swap(section->fields);
        }
    }

    // Published metadata stays valid until the next reset.
    [[nodiscard]] const Head& head() const noexcept { return head_; }
    [[nodiscard]] std::span<const Field> headers() const noexcept { return headers_.fields; }
    [[nodiscard]] std::span<const Field> trailers() const noexcept { return trailers_.fields; }

    [[nodiscard]] std::optional<std::string_view> header(std::string_view name) const noexcept {
        return detail::lookup(headers(), name);
    }

    [[nodiscard]] std::optional<std::string_view> trailer(std::string_view name) const noexcept {
        return detail::lookup(trailers(), name);
    }

    // BodyChunk borrows bytes from the current input buffer.
    [[nodiscard]] std::string_view body() const noexcept { return body_; }
    [[nodiscard]] std::uint64_t body_bytes() const noexcept { return body_bytes_; }
    [[nodiscard]] Error error() const noexcept { return error_; }
    [[nodiscard]] const Limits& limits() const noexcept { return limits_; }

private:
    enum class Phase {
        Head, Fixed, UntilEof, ChunkSize, ChunkData, ChunkCR, ChunkLF,
        TrailerSection, Done, Failed
    };

    struct Section {
        std::string bytes;
        std::vector<Field> fields;
    };

    State read_section(std::string_view& input, bool trailers) {
        using namespace detail;
        auto& section = trailers ? trailers_ : headers_;
        auto& bytes = section.bytes;
        const auto limit = trailers ? limits_.max_trailer_bytes : limits_.max_head_bytes;
        const auto count_limit = trailers ? limits_.max_trailers : limits_.max_headers;
        const auto base = bytes.size();
        const auto window = input.substr(0, limit - base);
        std::size_t scanned = 0;
        bool complete = false;
        // Locate the end before copying. A single feed may also contain body
        // bytes and the next message, neither of which may enter this buffer.
        while (scanned < window.size()) {
            const bool start = !trailers && lines_ == 0;
            const auto offset = base + scanned;
            const auto prefix = offset - line_begin_;
            auto part = window.substr(scanned);
            if (!start) {
                const auto room = (std::max)(limits_.max_field_bytes, std::size_t{2}) - prefix;
                part = part.substr(0, room);
            }
            const auto lf = part.find('\n');
            const auto take = lf == npos ? part.size() : lf + 1;
            const auto length = prefix + take;
            if (lf != npos) {
                const bool cr = lf != 0 ? part[lf - 1] == '\r' :
                                prefix != 0 && bytes.back() == '\r';
                if (!cr) return fail(Error::InvalidLineEnding);
                if (length == 2) {
                    if (start) return fail(Error::InvalidStartLine);
                    scanned += take;
                    complete = true;
                    break;
                }
            }

            if (start && mode_ == Mode::Request && url_end_ == npos) {
                // Track delimiters across fragments; even bytewise feeds stay linear.
                auto fragment = part.substr(0, take);
                if (method_end_ == npos) {
                    const auto space = fragment.find(' ');
                    if (space != npos) method_end_ = offset + space;
                }
                if (method_end_ != npos) {
                    const auto begin = method_end_ + 1;
                    const auto space = fragment.find(' ', begin > offset ? begin - offset : 0);
                    if (space != npos) url_end_ = offset + space;
                    const auto end = url_end_ == npos ? offset + take : url_end_;
                    if (end - begin > limits_.max_url_bytes) return fail(Error::UrlTooLong);
                }
            } else if (!start) {
                if (lines_ - (trailers ? 0 : 1) >= count_limit && (length > 1 || part[0] != '\r'))
                    return fail(trailers ? Error::TooManyTrailers : Error::TooManyHeaders);
                if (lf == npos && length >= (std::max)(limits_.max_field_bytes, std::size_t{2}))
                    return fail(Error::FieldTooLong);
            }
            scanned += take;
            if (lf == npos) break;
            ++lines_;
            line_begin_ = base + scanned;
        }

        if (scanned != 0) {
            bytes.append(window.data(), scanned);
            input.remove_prefix(scanned);
        }
        if (!complete) {
            if (bytes.size() == limit)
                return fail(trailers ? Error::TrailersTooLarge : Error::HeadTooLarge);
            return State::NeedMore;
        }
        const auto error = parse_section(section, trailers);
        if (error != Error::None) return fail(error);
        line_begin_ = lines_ = 0;
        if (!trailers) return State::HeadComplete;

        phase_ = Phase::Done;
        return section.fields.empty() ? State::Complete : State::Trailers;
    }

    Error parse_section(Section& section, bool trailers) {
        using namespace detail;
        // The section is now sealed. No pointer into it is taken before this point.
        View rest = section.bytes;
        if (!trailers) {
            const auto lf = rest.find('\n');
            const auto error = parse_start_line(rest.substr(0, lf - 1));
            if (error != Error::None) return error;
            rest.remove_prefix(lf + 1);
        }
        section.fields.reserve(lines_ - (trailers ? 0 : 1));
        while (rest.size() > 2) {
            const auto lf = rest.find('\n');
            const auto line = rest.substr(0, lf - 1);
            rest.remove_prefix(lf + 1);
            const auto colon = line.find(':');
            const auto name = line.substr(0, colon);
            if (colon == npos || !token(name)) return Error::InvalidFieldName;
            const auto value = trim(line.substr(colon + 1));
            if (!valid_text(value)) return Error::InvalidFieldValue;
            if (trailers && forbidden_trailer(name)) return Error::ForbiddenTrailer;
            section.fields.push_back({name, value});
        }
        return trailers ? Error::None : select_framing();
    }

    Error parse_start_line(std::string_view line) noexcept {
        using namespace detail;
        if (mode_ == Mode::Request) {
            if (method_end_ == npos || url_end_ == npos) return Error::InvalidStartLine;
            head_.method = line.substr(0, method_end_);
            head_.url = line.substr(method_end_ + 1, url_end_ - method_end_ - 1);
            head_.version = line.substr(url_end_ + 1);
            if (!token(head_.method)) return Error::InvalidMethod;
            if (!request_target(head_)) return Error::InvalidTarget;
        } else {
            if (line.size() < 13 || line[8] != ' ' || line[12] != ' ')
                return Error::InvalidStartLine;
            head_.version = line.substr(0, 8);
            if (!number(line.substr(9, 3), head_.status) ||
                head_.status < 100 || head_.status > 599)
                return Error::InvalidStatus;
            head_.reason = line.substr(13);
            if (!valid_text(head_.reason)) return Error::InvalidStartLine;
        }
        return head_.version == "HTTP/1.1" ? Error::None : Error::UnsupportedVersion;
    }

    Error select_framing() noexcept {
        using namespace detail;
        const auto status = head_.status;
        const bool tunnel = mode_ == Mode::ResponseToConnect && status >= 200 && status < 300;
        bool have_host = false;
        bool chunked = false;
        for (const auto& [name, value] : headers_.fields) {
            if (iequal(name, "Host") && mode_ == Mode::Request) {
                if (have_host) return Error::DuplicateHost;
                if (!authority(value)) return Error::InvalidHost;
                have_host = true;
                if (head_.authority.empty()) head_.authority = value;
            } else if (iequal(name, "Connection")) {
                if (!connection_options(value, head_.keep_alive)) return Error::InvalidConnection;
            } else if (!tunnel && iequal(name, "Content-Length")) {
                if (head_.content_length || chunked) return Error::ConflictingFraming;
                std::uint64_t length;
                if (!number(value, length)) return Error::InvalidContentLength;
                head_.content_length = length;
            } else if (!tunnel && iequal(name, "Transfer-Encoding")) {
                if (head_.content_length || chunked) return Error::ConflictingFraming;
                if (!iequal(value, "chunked")) return Error::UnsupportedTransferEncoding;
                chunked = true;
            }
        }
        if (mode_ == Mode::Request && !have_host) return Error::MissingHost;

        // RFC 9112 section 6.3. Bodyless responses take precedence over length.
        if (tunnel || status == 101) {
            head_.framing = Framing::Tunnel;
            head_.keep_alive = false;
            phase_ = Phase::Done;
        } else if (mode_ == Mode::ResponseToHead ||
                   (status >= 100 && status < 200) || status == 204 || status == 304) {
            phase_ = Phase::Done;
        } else if (chunked) {
            head_.framing = Framing::Chunked;
            phase_ = Phase::ChunkSize;
        } else if (head_.content_length) {
            remaining_ = *head_.content_length;
            if (remaining_ > limits_.max_body_bytes) return Error::BodyTooLarge;
            head_.framing = Framing::ContentLength;
            phase_ = remaining_ == 0 ? Phase::Done : Phase::Fixed;
        } else if (mode_ == Mode::Request) {
            phase_ = Phase::Done;
        } else {
            head_.framing = Framing::UntilEof;
            head_.keep_alive = false;
            phase_ = Phase::UntilEof;
        }
        // Chunked and EOF-delimited bodies still need parsing even when empty.
        head_.has_body = phase_ != Phase::Done;
        return Error::None;
    }

    Error read_chunk_line(std::string_view& input) {
        using namespace detail;
        // Reuse the still-unpublished trailer buffer only for split size lines.
        // In the common case the size and extensions are read directly in place.
        auto& partial = trailers_.bytes;
        const auto line_room = limits_.max_chunk_line_bytes - partial.size();
        const auto budget = limits_.max_chunk_overhead_bytes - chunk_overhead_;
        const auto max_read = (std::min<std::uint64_t>)(line_room, budget);
        const auto window = input.substr(0, static_cast<std::size_t>(max_read));
        const auto lf = window.find('\n');
        if (lf == npos) {
            if (window.size() == max_read)
                return budget < line_room ? Error::ChunkOverheadTooLarge : Error::ChunkLineTooLong;
            partial.append(window);
            chunk_overhead_ += window.size();
            input.remove_prefix(window.size());
            return Error::None;
        }
        View line = window.substr(0, lf + 1);
        input.remove_prefix(line.size());
        chunk_overhead_ += line.size();
        if (!partial.empty()) {
            partial.append(line);
            line = partial;
        }
        if (line.size() < 2 || line[line.size() - 2] != '\r') return Error::InvalidLineEnding;
        line.remove_suffix(2);
        const auto end = line.data() + line.size();
        const auto result = std::from_chars(line.data(), end, remaining_, 16);
        if (result.ec != std::errc{}) return Error::InvalidChunkSize;
        if (result.ptr != end && !chunk_extensions(View(result.ptr, end)))
            return Error::InvalidChunkExtension;
        if (remaining_ > limits_.max_body_bytes - body_bytes_) return Error::BodyTooLarge;
        partial.clear();
        if (remaining_ == 0) {
            phase_ = Phase::TrailerSection;
        } else {
            if (limits_.max_chunk_overhead_bytes - chunk_overhead_ < 2)
                return Error::ChunkOverheadTooLarge;
            chunk_overhead_ += 2; // Reserve the CRLF after the payload.
            phase_ = Phase::ChunkData;
        }
        return Error::None;
    }

    State fail(Error error) noexcept {
        // Never expose a partially validated section. Already published views
        // (in particular the head on a trailer error) remain valid.
        if (phase_ == Phase::Head) {
            head_ = {};
            headers_.fields.clear();
        } else if (phase_ == Phase::TrailerSection) {
            trailers_.fields.clear();
        }
        error_ = error;
        phase_ = Phase::Failed;
        return State::Error;
    }

    Limits limits_;
    Mode mode_;
    Phase phase_ = Phase::Head;
    Error error_ = Error::None;
    Head head_;
    Section headers_;
    Section trailers_;
    std::string_view body_;
    std::uint64_t body_bytes_ = 0;
    std::uint64_t remaining_ = 0;
    std::uint64_t chunk_overhead_ = 0;

    // Offsets, never pointers into storage that can still grow.
    std::size_t line_begin_ = 0;
    std::size_t lines_ = 0;
    std::size_t method_end_ = std::string_view::npos;
    std::size_t url_end_ = std::string_view::npos;
};

} // namespace http11

#endif /* HTTP11_HPP */
