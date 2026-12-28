#include "packet.hpp"
#include <arpa/inet.h>
#include <iostream>
#include <netinet/in.h>
#include <pthread.h>
#include <sched.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace std;

static void pin_to_core(int core_id) {
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(core_id, &cpuset);
  pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
}

int main() {
  pin_to_core(1);

  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    perror("socket");
    return 1;
  }

  int busy_poll_us = 50;
  setsockopt(sock, SOL_SOCKET, SO_BUSY_POLL, &busy_poll_us,
             sizeof(busy_poll_us));
#ifdef SO_PREFER_BUSY_POLL
  int prefer = 1;
  setsockopt(sock, SOL_SOCKET, SO_PREFER_BUSY_POLL, &prefer, sizeof(prefer));
#endif

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(9000);
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  if (::bind(sock, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0) {
    perror("bind");
    return 1;
  }

  cout << "Kernel echo listening on UDP:9000...\n";

  MarketPacket pkt{};
  sockaddr_in client{};
  socklen_t client_len = sizeof(client);

  while (true) {
    ssize_t n = recvfrom(sock, &pkt, sizeof(pkt), 0,
                         reinterpret_cast<sockaddr *>(&client), &client_len);
    if (n != static_cast<ssize_t>(sizeof(MarketPacket)) ||
        pkt.magic != PACKET_MAGIC || pkt.version != PACKET_VERSION) {
      continue;
    }
    sendto(sock, &pkt, sizeof(pkt), 0,
           reinterpret_cast<const sockaddr *>(&client), client_len);
  }
}
