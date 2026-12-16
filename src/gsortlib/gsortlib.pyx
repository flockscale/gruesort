from libc.stdint cimport int32_t, uint8_t, uint32_t
from libcpp.string cimport string
from libcpp.vector cimport vector
import numpy as np
from operator import index


cdef extern from "kernel.hpp" namespace "gsort":
    struct Format:
        size_t stride, offset, width
        bint signed_le
    struct Bound:
        string key
        uint32_t num, den
    vector[size_t] sort_records(uint8_t*, size_t, Format, const vector[Bound]&) except + nogil
    void huge(void*, size_t) noexcept nogil
    cppclass Merger:
        Merger(size_t, Format) except +
        void set(int32_t, const uint8_t*, size_t)
        void start() noexcept nogil
        int32_t fill(uint8_t*, size_t, size_t&) noexcept nogil


cdef Format _format(rs, ko, kl, kind) except *:
    cdef Format f
    rs, ko, kl = index(rs), index(ko), index(kl)
    if not (1 <= kl and 0 <= ko <= rs - kl):
        raise ValueError("key must be nonempty and within the record")
    if kind != "bytes" and not (kind in ("u64be", "i64le") and kl == 8):
        raise ValueError("expected bytes, u64be or i64le (integers need 8 bytes)")
    f.stride, f.offset, f.width, f.signed_le = rs, ko, kl, kind == "i64le"
    return f


cdef vector[Bound] _bounds(bounds, Format f) except *:
    cdef vector[Bound] result
    cdef Bound b
    minimum = b"\0" * (f.width - 1) + (b"\x80" if f.signed_le else b"\0")
    prev, pn, pd = None, 0, 1
    for item in bounds:
        key, num, den = item if isinstance(item, tuple) else (item, 0, 1)
        num, den = index(num), index(den)
        if not isinstance(key, bytes) or <size_t>len(key) != f.width or not 0 <= num <= den or not 1 <= den <= 0xFFFFFFFF:
            raise ValueError("expected a full key or (key, numerator, positive uint32 denominator)")
        if prev is None and (key != minimum or num):
            raise ValueError("first bound must be the minimum key")
        value = int.from_bytes(key, "little", signed=True) if f.signed_le else key
        if prev is not None and (value < prev or (value == prev and num * pd < pn * den)):
            raise ValueError("bounds must be nondecreasing")
        b.key, b.num, b.den = key, num, den
        result.push_back(b)
        prev, pn, pd = value, num, den
    if result.empty():
        raise ValueError("at least one bound required")
    return result


def sort_and_partition(buf, record_size, key_offset, key_length, key_type, bounds):
    """Sort writable contiguous uint8 buf in place. Return (buf, byte offset/size pairs).

    Equal keys may reorder. A (key, num, den) bound includes floor(equal*num/den)
    equal records in the preceding partitions.
    """
    cdef Format f = _format(record_size, key_offset, key_length, key_type)
    cdef uint8_t[::1] data = buf
    cdef vector[Bound] limits = _bounds(bounds, f)
    cdef vector[size_t] cuts
    cdef size_t i
    if buf is None or data.shape[0] % f.stride:
        raise ValueError("expected whole records")
    if not data.shape[0]:
        return buf, [(0, 0)] * <Py_ssize_t>limits.size()
    with nogil:
        cuts = sort_records(&data[0], data.shape[0], f, limits)
    return buf, [(cuts[i], cuts[i+1] - cuts[i]) for i in range(limits.size())]


cdef void _load(Merger* m, list pieces, int32_t i, object block, size_t stride) except *:
    cdef const uint8_t[::1] data = block
    if block is None or not data.shape[0]:
        m.set(i, NULL, 0)
        return
    if data.shape[0] % stride:
        raise ValueError("piece ends in a partial record")
    pieces[i] = data  # pin the export until this run needs its next piece
    m.set(i, &data[0], data.shape[0])


def merge_partitions(num_runs, get_block, batch_records, record_size, key_offset, key_length, key_type):
    """Yield recycled uint8 views. Each run ends on its first None or empty piece."""
    cdef Format f = _format(record_size, key_offset, key_length, key_type)
    cdef int32_t n = index(num_runs), i
    cdef size_t capacity, used = 0
    cdef uint8_t[::1] out
    cdef Merger* m
    batch_records = index(batch_records)
    if n < 0 or batch_records <= 0:
        raise ValueError("need nonnegative run count and positive batch size")
    if not n:
        return
    buffer = np.empty(batch_records * f.stride, dtype=np.uint8)
    capacity = buffer.size
    out = buffer
    huge(&out[0], capacity)
    pieces = [None] * n
    depths = [0] * n
    m = new Merger(n, f)
    try:
        for i in range(n):
            _load(m, pieces, i, get_block(i, 0), f.stride)
        with nogil:
            m.start()
        while True:
            with nogil:
                i = m.fill(&out[0], capacity, used)
            if used == capacity:
                yield buffer[:]
                used = 0
                if i < 0:
                    continue
            if i >= 0:
                pieces[i] = None
                depths[i] += 1
                _load(m, pieces, i, get_block(i, depths[i]), f.stride)
            elif used:
                yield buffer[:used]
                return
            else:
                return
    finally:
        del m
        pieces.clear()
