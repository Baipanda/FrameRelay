#pragma once
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace fr {
inline void require(bool ok, const char *why) {
  if (!ok)
    throw std::runtime_error(why);
}
inline int checked(int v) {
  if (v < 0)
    throw std::system_error(errno, std::generic_category());
  return v;
}
struct FD {
  int n = -1;
  FD() = default;
  explicit FD(int fd) : n(checked(fd)) {}
  FD(const FD &) = delete;
  FD(FD &&o) noexcept : n(std::exchange(o.n, -1)) {}
  FD &operator=(FD &&o) noexcept {
    std::swap(n, o.n);
    return *this;
  }
  ~FD() {
    if (n >= 0)
      close(n);
  }
};
// Abstract namespace sockets are released by the kernel on process exit.
inline FD endpoint(std::string name, bool server) {
  sockaddr_un a{};
  a.sun_family = AF_UNIX;
  require(!name.empty() && name.size() < sizeof(a.sun_path), "socket name");
  memcpy(a.sun_path + 1, name.data(), name.size());
  socklen_t len = offsetof(sockaddr_un, sun_path) + 1 + name.size();
  FD s(socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0));
  if (server) {
    checked(bind(s.n, (sockaddr *)&a, len));
    checked(listen(s.n, 64));
  } else {
    checked(connect(s.n, (sockaddr *)&a, len));
  }
  return s;
}
constexpr int seals = F_SEAL_WRITE | F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL;
constexpr uint32_t limit = 1 << 20;
struct Message {
  uint64_t ts = 0;
  uint32_t size = 0;
  char op = 0;
  char topic[51]{};
};
static_assert(sizeof(Message) == 64);
inline Message msg(char op, const std::string &topic = "") {
  Message m{};
  m.op = op;
  require(topic.size() < sizeof(m.topic), "topic too long");
  memcpy(m.topic, topic.data(), topic.size());
  return m;
}
inline bool send_packet(int socket, Message m, int fd = -1) {
  iovec io{&m, sizeof(m)};
  msghdr h{};
  h.msg_iov = &io;
  h.msg_iovlen = 1;
  alignas(cmsghdr) unsigned char control[CMSG_SPACE(sizeof(int))]{};
  if (fd >= 0) {
    h.msg_control = control;
    h.msg_controllen = sizeof(control);
    auto c = CMSG_FIRSTHDR(&h);
    c->cmsg_level = SOL_SOCKET;
    c->cmsg_type = SCM_RIGHTS;
    c->cmsg_len = CMSG_LEN(sizeof(int));
    memcpy(CMSG_DATA(c), &fd, sizeof(fd));
  }
  return sendmsg(socket, &h, MSG_NOSIGNAL) == sizeof(m);
}
struct Packet {
  Message m{};
  FD fd;
};
inline Packet receive(int socket) {
  Packet p;
  iovec io{&p.m, sizeof(p.m)};
  msghdr h{};
  h.msg_iov = &io;
  h.msg_iovlen = 1;
  alignas(cmsghdr) unsigned char control[CMSG_SPACE(sizeof(int))]{};
  h.msg_control = control;
  h.msg_controllen = sizeof(control);
  auto n = recvmsg(socket, &h, MSG_CMSG_CLOEXEC);
  int descriptors = 0;
  for (auto c = CMSG_FIRSTHDR(&h); c; c = CMSG_NXTHDR(&h, c)) {
    if (c->cmsg_level != SOL_SOCKET || c->cmsg_type != SCM_RIGHTS)
      continue;
    for (size_t i = 0; i + sizeof(int) <= c->cmsg_len - CMSG_LEN(0);
         i += sizeof(int)) {
      int id;
      memcpy(&id, CMSG_DATA(c) + i, sizeof(id));
      p.fd = FD(id);
      ++descriptors;
    }
  }
  require(n == sizeof(Message) && !(h.msg_flags & (MSG_TRUNC | MSG_CTRUNC)) &&
              p.m.topic[50] == 0,
          "disconnected or malformed packet");
  require(descriptors == (p.m.op == 'F'), "descriptor count");
  if (descriptors) {
    struct stat st {};
    require(p.m.size && p.m.size <= limit && fstat(p.fd.n, &st) == 0 &&
                S_ISREG(st.st_mode) && st.st_size == p.m.size &&
                fcntl(p.fd.n, F_GET_SEALS) == seals,
            "invalid frame");
  }
  return p;
}
struct Mapping {
  void *data;
  size_t size;
  Mapping(int fd, size_t n, int prot)
      : data(mmap(nullptr, n, prot,
                  prot == PROT_READ ? MAP_PRIVATE : MAP_SHARED, fd, 0)),
        size(n) {
    if (data == MAP_FAILED)
      checked(-1);
  }
  Mapping(const Mapping &) = delete;
  ~Mapping() { munmap(data, size); }
};
} // namespace fr
