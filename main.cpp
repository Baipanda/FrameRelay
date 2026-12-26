#include "ring.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <iostream>
#include <sys/wait.h>
#include <vector>
using namespace relay;
using Clock = std::chrono::steady_clock;
void check(bool v) {
  if (!v)
    throw std::runtime_error("check failed");
}

template <size_t Bytes> struct Frame {
  uint32_t seq;
  int64_t stamp;
  std::array<unsigned char, Bytes> payload;
};

template <size_t Bytes> void run(unsigned count, bool copy, bool verify) {
  using F = Frame<Bytes>;
  Ring<F, 8> queue(UINT32_MAX - 4);
  std::vector<double> us;
  us.reserve(count);
  auto pid = fork();
  check(pid >= 0);
  if (pid == 0) {
    F local;
    for (unsigned i = 0; i < count; i++) {
      auto result = queue.send([&](F &slot) {
        F &dest = copy ? local : slot;
        dest.seq = i;
        dest.stamp = Clock::now().time_since_epoch().count();
        dest.payload.fill(static_cast<unsigned char>(i));
        if (copy)
          std::memcpy(&slot, &local, sizeof(F));
      });
      if (result != Result::ok)
        _exit(2);
    }
    _exit(0);
  }
  auto start = Clock::now();
  for (unsigned i = 0; i < count; i++) {
    check(queue.receive([&](const F &f) {
      check(f.seq == i && f.payload.front() == (i & 255) &&
            f.payload.back() == (i & 255));
      if (verify)
        for (auto b : f.payload)
          check(b == (i & 255));
      us.push_back(
          std::chrono::duration<double, std::micro>(
              Clock::now().time_since_epoch() - Clock::duration(f.stamp))
              .count());
    }) == Result::ok);
  }
  auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
  int status;
  check(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
        WEXITSTATUS(status) == 0);
  std::sort(us.begin(), us.end());
  std::cout << (copy ? "copy" : "direct") << " bytes=" << Bytes
            << " frames=" << count << " fps=" << count / seconds
            << " p50_us=" << us[count / 2] << " p99_us=" << us[count * 99 / 100]
            << std::endl;
}
int main(int argc, char **argv) {
  std::string mode = argc == 2 ? argv[1] : "";
  if (mode == "test") {
    Ring<int, 2> q;
    for (int i : {1, 2})
      check(q.send([&](int &n) { n = i; }) == Result::ok);
    check(q.send([](int &) { check(false); }, Policy::reject) == Result::full);
    for (int i : {1, 2})
      check(q.receive([&](int n) { check(i == n); }) == Result::ok);
    check(q.receive([](int) {}) == Result::timeout);
    try {
      q.send([](int &) { throw 1; });
    } catch (int) {
    }
    q.send([](int &n) { n = 42; });
    try {
      q.receive([](int) { throw 1; });
    } catch (int) {
    }
    check(q.receive([](int n) { check(n == 42); }) == Result::ok);
    run<4096>(20000, false, true);
  } else if (mode == "bench") {
    for (bool copy : {true, false}) {
      run<4096>(50000, copy, false);
      run<262144>(5000, copy, false);
    }
  } else {
    std::cerr << "usage: relay test|bench\n";
    return 1;
  }
}
