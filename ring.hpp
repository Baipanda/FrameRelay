#pragma once
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <linux/futex.h>
#include <new>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <system_error>
#include <unistd.h>

namespace relay {
using Cursor = std::atomic<uint32_t>;
static_assert(Cursor::is_always_lock_free && sizeof(Cursor) == 4);
enum class Policy { wait, reject };
enum class Result { ok, full, timeout };

// One writer and one reader, in processes related by fork.
// Each callback borrows a slot until it returns. Never retain its address.
template <class Frame, uint32_t N> class Ring {
  static_assert(N && !(N & (N - 1)) && N < (1u << 31));
  static_assert(std::is_trivially_destructible_v<Frame> &&
                std::is_nothrow_default_constructible_v<Frame>);
  struct Shared {
    alignas(64) Cursor head;
    alignas(64) Cursor tail;
    alignas(64) Frame frames[N];
    explicit Shared(uint32_t start) : head(start), tail(start) {}
  };
  Shared *s;
  static bool wait_change(Cursor &cursor, uint32_t old) {
    // Bound a single sleep so a dead peer cannot block us forever.
    timespec limit{1, 0};
    long rc = syscall(SYS_futex, &cursor, FUTEX_WAIT, old, &limit, nullptr, 0);
    if (rc == 0 || errno == EAGAIN || errno == EINTR)
      return true;
    if (errno == ETIMEDOUT)
      return cursor.load(std::memory_order_acquire) != old;
    throw std::system_error(errno, std::generic_category(), "futex");
  }
  static void advance(Cursor &cursor, uint32_t old) {
    cursor.store(old + 1, std::memory_order_release);
    syscall(SYS_futex, &cursor, FUTEX_WAKE, 1, nullptr, nullptr, 0);
  }

public:
  explicit Ring(uint32_t start = 0) {
    void *p = mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE,
                   MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED)
      throw std::system_error(errno, std::generic_category(), "mmap");
    s = new (p) Shared(start);
  }
  Ring(const Ring &) = delete;
  Ring &operator=(const Ring &) = delete;
  ~Ring() { munmap(s, sizeof(Shared)); }
  template <class Fill> Result send(Fill fill, Policy policy = Policy::wait) {
    auto h = s->head.load(std::memory_order_relaxed);
    for (;;) {
      auto t = s->tail.load(std::memory_order_acquire);
      if (h - t < N)
        break;
      if (policy == Policy::reject)
        return Result::full;
      if (!wait_change(s->tail, t))
        return Result::timeout;
    }
    fill(s->frames[h & (N - 1)]);
    advance(s->head, h);
    return Result::ok;
  }
  template <class Read> Result receive(Read read) {
    auto t = s->tail.load(std::memory_order_relaxed);
    while (s->head.load(std::memory_order_acquire) == t)
      if (!wait_change(s->head, t))
        return Result::timeout;
    read(static_cast<const Frame &>(s->frames[t & (N - 1)]));
    advance(s->tail, t);
    return Result::ok;
  }
};
} // namespace relay
