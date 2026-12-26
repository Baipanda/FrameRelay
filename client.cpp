#include "wire.hpp"
#include <chrono>
#include <iostream>
#include <thread>
using namespace fr;
int main(int argc, char **argv) try {
  require(argc >= 3, "frame NAME stats|pub TOPIC|sub TOPIC COUNT "
                     "latest|drop|record [delay_ms]");
  auto s = endpoint(argv[1], false);
  std::string action = argv[2];
  if (action == "stats") {
    require(send_packet(s.n, msg('?')), "send");
    auto m = receive(s.n).m;
    std::cout << "published=" << m.ts << " delivered=" << m.topic
              << " dropped=" << m.size << "\n";
    return 0;
  }
  require(argc >= 4 && *argv[3], "topic required");
  if (action == "pub") {
    while (std::cin.peek() != EOF) {
      Message m = msg('F', argv[3]);
      require(bool(std::cin.read(reinterpret_cast<char *>(&m), 12)) && m.size &&
                  m.size <= limit,
              "input header");
      FD fd(memfd_create("frame", MFD_CLOEXEC | MFD_ALLOW_SEALING));
      checked(ftruncate(fd.n, m.size));
      {
        Mapping w(fd.n, m.size, PROT_WRITE);
        require(bool(std::cin.read(static_cast<char *>(w.data), m.size)),
                "short frame");
      }
      checked(fcntl(fd.n, F_ADD_SEALS, seals));
      require(send_packet(s.n, m, fd.n) && receive(s.n).m.op == 'K', "publish");
    }
  } else {
    require(action == "sub" && argc >= 6,
            "sub TOPIC COUNT latest|drop|record [delay_ms]");
    std::string policy = argv[5];
    require(policy == "latest" || policy == "drop" || policy == "record",
            "policy");
    auto count = std::stoull(argv[4]);
    require(
        send_packet(
            s.n, msg(policy == "latest" ? 'L' : policy == "record" ? 'R' : 'S',
                     argv[3])) &&
            receive(s.n).m.op == 'K',
        "subscribe");
    std::cerr << "ready" << std::endl;
    for (uint64_t i = 0; !count || i < count; i++) {
      auto p = receive(s.n);
      require(p.m.op == 'F', "expected frame");
      Mapping r(p.fd.n, p.m.size, PROT_READ);
      std::cout.write(reinterpret_cast<char *>(&p.m), 12)
          .write(static_cast<char *>(r.data), p.m.size)
          .flush();
      require(bool(std::cout), "output");
      if (argc > 6)
        std::this_thread::sleep_for(
            std::chrono::milliseconds(std::stoul(argv[6])));
      require(send_packet(s.n, msg('A')), "ack");
    }
  }
} catch (const std::exception &e) {
  std::cerr << e.what() << "\n";
  return 1;
}
