#include "packet.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <cstdint>
#include <iostream>
#include <netinet/in.h>
#include <pthread.h>
#include <sched.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <vector>

using namespace std;

static void pin_to_core(int core_id) {
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(core_id, &cpuset);
  pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
}

int main(int argc, char **argv) {
  if (argc < 2) {
    cerr << "Usage: " << argv[0] << " <receiver_ip>\n";
    return 1;
  }

  pin_to_core(1);

  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    perror("socket");
    return 1;
  }

  // Timeout so a lost packet never hangs the benchmark
  timeval tv{};
  tv.tv_sec = 0;
  tv.tv_usec = 200'000; // 200 ms
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

  int busy_poll_us = 50;
  setsockopt(sock, SOL_SOCKET, SO_BUSY_POLL, &busy_poll_us,
             sizeof(busy_poll_us));
#ifdef SO_PREFER_BUSY_POLL
  int prefer = 1;
  setsockopt(sock, SOL_SOCKET, SO_PREFER_BUSY_POLL, &prefer, sizeof(prefer));
#endif

  sockaddr_in dest{};
  dest.sin_family = AF_INET;
  dest.sin_port = htons(9000);
  if (inet_pton(AF_INET, argv[1], &dest.sin_addr) != 1) {
    cerr << "Invalid IP: " << argv[1] << "\n";
    return 1;
  }

  constexpr uint64_t WARMUP = 2'000;
  constexpr uint64_t SAMPLES = 100'000;
  vector<uint64_t> rtts;
  rtts.reserve(SAMPLES);
  uint64_t timeouts = 0;

  MarketPacket pkt{};
  MarketPacket reply{};

  for (uint64_t i = 1; i <= WARMUP + SAMPLES; ++i) {
    pkt.seq = i;
    pkt.magic = PACKET_MAGIC;
    pkt.version = PACKET_VERSION;
    pkt.msg_type = static_cast<uint16_t>(MsgType::Trade);
    pkt.symbol_id = static_cast<uint32_t>(i % 10);
    pkt.price = 100.0;
    pkt.qty = 10;
    pkt.side = 'B';

    const uint64_t t0 = now_ns();
    pkt.timestamp_ns = t0;

    if (sendto(sock, &pkt, sizeof(pkt), 0,
               reinterpret_cast<const sockaddr *>(&dest), sizeof(dest)) < 0) {
      perror("sendto");
      return 1;
    }

    // Wait for the matching echo
    while (true) {
      ssize_t n = recvfrom(sock, &reply, sizeof(reply), 0, nullptr, nullptr);
      if (n < 0) {
        ++timeouts;
        break;
      }
      if (n == static_cast<ssize_t>(sizeof(MarketPacket)) && reply.seq == i) {
        const uint64_t rtt_ns = now_ns() - t0;
        if (i > WARMUP) {
          rtts.push_back(rtt_ns);
        }
        break;
      }
    }
  }

  close(sock);

  if (rtts.empty()) {
    cerr << "No replies received (timeouts=" << timeouts << ")\n";
    return 1;
  }

  sort(rtts.begin(), rtts.end());
  uint64_t sum = 0;
  for (uint64_t x : rtts)
    sum += x;

  const size_t n = rtts.size();
  const double avg_us = static_cast<double>(sum) / n / 1000.0;
  const double p50_us = rtts[(n - 1) * 50 / 100] / 1000.0;
  const double p99_us = rtts[(n - 1) * 99 / 100] / 1000.0;
  const double p999_us = rtts[(n - 1) * 999 / 1000] / 1000.0;
  const double max_us = rtts[n - 1] / 1000.0;

  cout << "target: " << argv[1] << " | samples: " << n
       << " | timeouts: " << timeouts << " | avg_rtt_us: " << avg_us
       << " | p50_rtt_us: " << p50_us << " (one-way ~" << (p50_us / 2.0)
       << " us)"
       << " | p99_rtt_us: " << p99_us << " | p99.9_rtt_us: " << p999_us
       << " | max_rtt_us: " << max_us << "\n";
  return 0;
}
