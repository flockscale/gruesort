#pragma once
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>
#ifdef __linux__
#include <sys/mman.h>
#include <unistd.h>
#endif

namespace gsort {
using Byte = std::uint8_t;
using Id = std::int32_t;

struct Format {
    size_t stride, offset, width;
    bool signed_le;

    // A sortable prefix, including every bit of either numeric type.
    uint64_t prefix(const Byte* key) const {
        uint64_t x = 0;
        if (width >= 8) std::memcpy(&x, key, 8);
        else std::memcpy(&x, key, width);
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
        if (!signed_le) x = __builtin_bswap64(x);
#else
        if (signed_le) x = __builtin_bswap64(x);
#endif
        return signed_le ? x ^ (uint64_t{1} << 63) : x;
    }

    int tail(const Byte* a, const Byte* b) const {
        return width > 8 ? std::memcmp(a + 8, b + 8, width - 8) : 0;
    }
};

struct Bound {
    std::string key;
    uint32_t num, den;
};

inline void huge(void* addr, size_t bytes) {
#if defined(__linux__) && defined(MADV_HUGEPAGE)
    if (bytes < (2u << 20)) return;
    size_t page = sysconf(_SC_PAGESIZE);
    size_t skip = (page - uintptr_t(addr) % page) % page;
    madvise(static_cast<char*>(addr) + skip, (bytes - skip) / page * page, MADV_HUGEPAGE);
#endif
}

constexpr size_t bins = 4096, lanes = 32;

// Specialize just the common stride so the compiler can inline the copies.
template<size_t Fixed>
class Sorter {
    Format f;
    size_t stride() const { return Fixed ? Fixed : f.stride; }
    size_t cap;
    std::unique_ptr<Byte[]> tmp;
    std::unique_ptr<uint64_t[]> order;

    // bit is a multiple of four. Right-pad the last digit with zeros.
    unsigned digit(const Byte* r, size_t bit) const {
        auto k = r + f.offset;
        if (f.signed_le) return (f.prefix(k) << bit) >> 52;
        size_t i = bit / 8;
        unsigned pair = (unsigned(k[i]) << 8) | (i+1 < f.width ? k[i+1] : 0);
        return (pair >> (4 - bit%8)) & 4095;
    }

    uint64_t window(const Byte* r, size_t bit) const {
        auto k = r + f.offset;
        if (f.signed_le) return f.prefix(k) << bit;
        size_t i = bit / 8;
        Format suffix{stride(), 0, f.width-i, false};
        return suffix.prefix(k+i) << (bit%8);
    }

    // Each lane keeps its displaced record in a slot of the current bin.
    // A swap finalizes the destination. Retire the lane once its slot
    // also has the right digit and there are no more slots to start.
    void distribute(Byte* a, size_t bit, size_t* end) {
        const size_t s = stride();
        Byte* next[bins];
        size_t sum = 0;
        for (size_t b = 0; b < bins; ++b) {
            next[b] = a + sum*s;
            sum += end[b];
            end[b] = sum;
        }
        for (unsigned b = 0; b < bins; ++b) {
            Byte* slot[lanes];
            Byte* stop = a + end[b]*s;
            unsigned active = 0;
            while (active < lanes && next[b] < stop) {
                slot[active++] = next[b];
                next[b] += s;
            }
            unsigned j = 0;
            while (active) {
                Byte* r = slot[j];
                unsigned d = digit(r, bit);
                if (d != b) {
                    Byte* p = next[d];
                    next[d] += s;
                    if (next[d] < a + end[d]*s) {
                        __builtin_prefetch(next[d], 1);
                        if (s > 64) __builtin_prefetch(next[d]+64, 1);
                    }
                    std::swap_ranges(r, r+s, p);
                    ++j;
                } else if (next[b] < stop) {
                    slot[j++] = next[b];
                    next[b] += s;
                } else {
                    --active;
                    slot[j] = slot[active];
                }
                if (j == active) j = 0;
            }
        }
    }

    void local(Byte* a, unsigned n, size_t bit) {
        const size_t s = stride();
        auto work = tmp.get();
        auto words = order.get();
        unsigned end[512] = {};
        for (unsigned i = 0; i < n; ++i)
            ++end[digit(a+i*s, bit) >> 3];
        unsigned sum = 0;
        for (auto& e : end) {
            unsigned count = e;
            e = sum;
            sum += count;
        }
        for (unsigned i = 0; i < n; ++i) {
            uint64_t p = window(a+i*s, bit);
            std::memcpy(work+i*s, a+i*s, s);
            words[end[p >> 55]++] = (p & ~uint64_t(65535)) | i;
        }
        unsigned start = 0;
        for (unsigned e : end) {
            if (e > start+1) std::sort(words+start, words+e);
            start = e;
        }
        auto source = [&](uint64_t w) { return work + uint16_t(w)*s; };
        // Repair prefix ties before gathering, moving only 8-byte words.
        if (bit+48 < f.width*8) {
            for (unsigned i = 1; i < n; ++i) {
                if (words[i] >> 16 != words[i-1] >> 16) continue;
                unsigned first = i-1;
                while (++i < n && words[i] >> 16 == words[first] >> 16) {}
                std::sort(words+first, words+i, [&](uint64_t x, uint64_t y) {
                    if (f.signed_le) return window(source(x), bit) < window(source(y), bit);
                    size_t skip = (bit+48)/8;
                    return std::memcmp(source(x)+f.offset+skip, source(y)+f.offset+skip,
                                       f.width-skip) < 0;
                });
            }
        }
        for (unsigned i = 0; i < n; ++i) {
            if (i+16 < n) __builtin_prefetch(source(words[i+16]));
            std::memcpy(a+i*s, source(words[i]), s);
        }
    }

    void sort(Byte* a, size_t n, size_t bit) {
        const size_t s = stride();
        while (n > 1 && bit < f.width*8) {
            if (n <= cap) return local(a, n, bit);
            size_t end[bins] = {};
            for (size_t i = 0; i < n; ++i) ++end[digit(a+i*s, bit)];
            size_t big = std::max_element(end, end+bins) - end;
            if (end[big] == n) {
                bit += 12;
                // Jump past a long common prefix without moving any records.
                if (!f.signed_le && bit < f.width*8) {
                    size_t from = bit/8, to = f.width;
                    auto k = a + f.offset;
                    for (size_t i = 1; i < n && to > from; ++i) {
                        if (std::memcmp(k+from, k+i*s+from, to-from))
                            to = std::mismatch(k+from, k+to, k+i*s+from).first - k;
                    }
                    bit = std::max(bit, to*8);
                }
                continue;
            }
            distribute(a, bit, end);
            bit += 12;
            if (bit >= f.width*8) return;
            // All recursive calls are on at most half the records.
            size_t start = 0;
            for (size_t b = 0; b < bins; ++b) {
                size_t count = end[b]-start;
                if (b != big && count > 1) {
                    if (count <= cap) local(a+start*s, count, bit);
                    else sort(a+start*s, count, bit);
                }
                start = end[b];
            }
            start = big ? end[big-1] : 0;
            a += start*s;
            n = end[big]-start;
        }
    }

public:
    Sorter(Byte* a, size_t n, Format format) : f(format),
        cap(std::min({n/2, size_t(65536), 6553600/stride()})),
        tmp(new Byte[cap*stride()]), order(new uint64_t[cap]) {
        huge(tmp.get(), cap*stride());
        sort(a, n, 0);
    }
};

inline std::vector<size_t> sort_records(Byte* data, size_t bytes, Format f,
                                        const std::vector<Bound>& bounds) {
    const size_t n = bytes / f.stride;
    if (f.stride == 100) Sorter<100>{data, n, f};
    else Sorter<0>{data, n, f};

    auto key = [&](size_t i) { return data + i*f.stride + f.offset; };
    std::vector<size_t> cuts;
    cuts.reserve(bounds.size()+1);
    size_t lower = 0;
    for (const Bound& b : bounds) {
        auto k = reinterpret_cast<const Byte*>(b.key.data());
        uint64_t p = f.prefix(k);
        auto cut = [&](bool upper) {
            size_t lo = lower, hi = n;
            while (lo < hi) {
                size_t mid = lo + (hi-lo)/2;
                uint64_t q = f.prefix(key(mid));
                if (q < p || (q == p && f.tail(key(mid), k) < int(upper))) lo = mid+1;
                else hi = mid;
            }
            return lo;
        };
        lower = cut(false); // Always search from the first equal, never a split.
        size_t i = lower;
        if (b.num && i < n && f.prefix(key(i)) == p && !f.tail(key(i), k)) {
            size_t equal = cut(true) - i;
            i += equal / b.den * b.num + (equal % b.den) * uint64_t(b.num) / b.den;
        }
        cuts.push_back(i * f.stride);
    }
    cuts.push_back(bytes);
    return cuts;
}

// Internal nodes cache losers. Only the previous winner can be replaced.
class Merger {
    struct Run { const Byte *p, *end; };
    struct Head { uint64_t key; Id id; };
    Format f;
    std::vector<Run> runs;
    std::vector<Head> tree;
    Head top{0, -1};

    Head head(Id i) const {
        auto r = runs[i];
        return r.p == r.end ? Head{UINT64_MAX, -1} : Head{f.prefix(r.p + f.offset), i};
    }
    Head play(size_t node, Head x, Head y) {
        bool swap = x.key > y.key;
        if (x.key == y.key) {
            if (x.id < 0 || y.id < 0) swap = x.id < 0;
            else {
                int cmp = f.tail(runs[x.id].p + f.offset, runs[y.id].p + f.offset);
                swap = cmp ? cmp > 0 : x.id > y.id;
            }
        }
        tree[node] = swap ? x : y;
        return swap ? y : x;
    }
    Head build(size_t node) {
        if (node >= runs.size()) return head(node - runs.size());
        return play(node, build(2*node), build(2*node+1));
    }
    void replay(Id i) {
        Head x = head(i);
        for (size_t j = (runs.size()+i)/2; j; j /= 2) x = play(j, x, tree[j]);
        top = x;
    }

public:
    Merger(size_t n, Format format) : f(format), runs(n), tree(n) {}
    void set(Id i, const Byte* p, size_t bytes) {
        runs[i] = {p, bytes ? p+bytes : p};
        if (top.id >= 0) replay(i);
    }
    void start() { top = build(1); }
    Id fill(Byte* out, size_t capacity, size_t& used) {
        while (used < capacity && top.id >= 0) {
            Id i = top.id;
            auto& r = runs[i];
            std::memcpy(out + used, r.p, f.stride);
            used += f.stride;
            r.p += f.stride;
            if (r.p == r.end) return i;
            replay(i);
        }
        return -1;
    }
};
} // namespace gsort
