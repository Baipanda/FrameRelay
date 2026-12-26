#include "wire.hpp"
#include <iostream>
#include <map>
#include <memory>
#include <poll.h>
#include <vector>
using namespace fr;
struct Peer {
  FD socket;
  std::string topic;
  bool busy = false, latest = false, recorder = false;
  FD waiting;
  Peer(Peer &&) = default;
  ~Peer() {
    if (waiting.n >= 0)
      send_packet(waiting.n, msg('N'));
  }
  std::shared_ptr<Packet> pending;
  explicit Peer(FD f) : socket(std::move(f)) {}
};
class Broker {
  std::map<int, Peer> peers;
  uint64_t published = 0, delivered = 0, dropped = 0;
  void deliver(Peer &s, const Packet &p) {
    s.busy = send_packet(s.socket.n, p.m, p.fd.n);
    if (s.busy)
      ++delivered;
    else {
      ++dropped;
      shutdown(s.socket.n, SHUT_RDWR);
    }
  }
  void handle(Peer &client) {
    int fd = client.socket.n;
    auto p = std::make_shared<Packet>(receive(fd));
    auto &m = p->m;
    if (!client.topic.empty()) {
      require(m.op == 'A' && client.busy, "unexpected ack");
      client.busy = false;
      if (client.waiting.n >= 0) {
        send_packet(client.waiting.n, msg('K'));
        client.waiting = FD{};
      }
      if (client.pending) {
        deliver(client, *client.pending);
        client.pending.reset();
      }
      return;
    }
    if (m.op == 'S' || m.op == 'L' || m.op == 'R') {
      require(*m.topic, "missing topic");
      if (m.op == 'R') {
        for (auto &item : peers)
          require(!item.second.recorder || item.second.topic != m.topic,
                  "recorder already registered");
        client.recorder = true;
      }
      client.topic = m.topic;
      client.latest = m.op == 'L';
    } else if (m.op == 'F') {
      require(*m.topic, "missing topic");
      Peer *recorder = nullptr;
      for (auto &item : peers) {
        auto &peer = item.second;
        if (peer.topic == m.topic && peer.recorder)
          recorder = &peer;
      }
      // Reject competing producers before delivering a partial broadcast.
      if (recorder && recorder->busy) {
        send_packet(fd, msg('N'));
        return;
      }
      if (recorder)
        recorder->waiting = FD(checked(fcntl(fd, F_DUPFD_CLOEXEC, 0)));
      ++published;
      for (auto &item : peers) {
        auto &s = item.second;
        if (s.topic != m.topic)
          continue;
        if (!s.busy)
          deliver(s, *p);
        else if (!s.latest)
          ++dropped;
        else {
          if (s.pending)
            ++dropped;
          s.pending = p;
        }
      }
      if (recorder)
        return;
    } else if (m.op == '?') {
      auto result = msg('I', std::to_string(delivered));
      result.ts = published;
      result.size = static_cast<uint32_t>(dropped);
      require(send_packet(fd, result), "stats");
      return;
    } else
      throw std::runtime_error("unknown operation");
    require(send_packet(fd, msg('K')), "response");
  }

public:
  void run(std::string name) {
    auto server = endpoint(name, true);
    for (;;) {
      std::vector<pollfd> events{{server.n, POLLIN, 0}};
      for (auto &item : peers)
        events.push_back({item.first, POLLIN, 0});
      if (poll(events.data(), events.size(), -1) < 0) {
        if (errno == EINTR)
          continue;
        checked(-1);
      }
      if (events[0].revents & POLLIN) {
        FD incoming(
            accept4(server.n, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK));
        ucred cred{};
        socklen_t len = sizeof(cred);
        if (peers.size() < 128 &&
            getsockopt(incoming.n, SOL_SOCKET, SO_PEERCRED, &cred, &len) == 0 &&
            cred.uid == geteuid()) {
          int key = incoming.n;
          peers.emplace(key, Peer(std::move(incoming)));
        }
      }
      for (size_t i = 1; i < events.size(); ++i) {
        auto e = events[i];
        if (!e.revents)
          continue;
        try {
          handle(peers.at(e.fd));
        } catch (const std::exception &) {
          peers.erase(e.fd);
        }
      }
    }
  }
};
int main(int argc, char **argv) try {
  require(argc == 2, "broker NAME");
  Broker().run(argv[1]);
} catch (const std::exception &e) {
  std::cerr << e.what() << "\n";
  return 1;
}
