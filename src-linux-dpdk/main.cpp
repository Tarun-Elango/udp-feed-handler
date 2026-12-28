#include <algorithm>
#include <array>
#include <atomic>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <netinet/in.h> // IPPROTO_UDP
#include <sys/types.h>
#include <vector>

#include <rte_byteorder.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_ip.h>
#include <rte_lcore.h>
#include <rte_mbuf.h>
#include <rte_udp.h>

#include "packet.hpp"
// #include "rte_mbuf_core.h"

// linux
// g++ -std=c++20 -O3 -march=native -pthread -Wall -Wextra src-linux/main.cpp -o
// handler dpdk bench full burst + occational burst

// static void pin_thread_to_core(int core_id) {
//   cpu_set_t cpuset;
//   CPU_ZERO(&cpuset);
//   CPU_SET(core_id, &cpuset);
//   int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t),
//   &cpuset); if (rc != 0) {
//     std::cerr << "Failed to pin thread to core " << core_id << ": " << rc
//               << "\n";
//   }
// }
using namespace std;
constexpr uint16_t LISTEN_PORT = 9000;
constexpr uint16_t RX_RING_SIZE = 1024;
constexpr uint16_t TX_RING_SIZE = 1024; // dummy not neede
constexpr uint32_t NUM_MBUFS = 8191;    // 2^13 - 1
constexpr uint32_t MBUF_CACHE_SIZE = 250;
constexpr uint16_t BURST_SIZE = 32;
constexpr bool ECHO_MODE =
    false; // true = RTT echo benchmark, false = 5M burst benchmark
static atomic<bool> g_running{true};

static void handle_signal(int) { g_running.store(false, memory_order_relaxed); }

#if defined(__APPLE__) && (defined(__aarch64__) || defined(__arm64__))
constexpr size_t CACHE_LINE_SIZE = 128;
#else
constexpr size_t CACHE_LINE_SIZE = 64;
#endif

constexpr size_t POOL_SIZE = 4096;
// ensure its power of 2,
// 2 power has one 1 bit, if we && with -1, it should result in 0000
// 1000 && 0111 = 0000 GOOD
// 0110 && 0101 = 0100 BAD
static_assert((POOL_SIZE & (POOL_SIZE - 1)) == 0,
              "POOL_SIZE must be a power of 2");

struct alignas(CACHE_LINE_SIZE) PacketSlot {
  MarketPacket pkt{};
};

// packet slot to start at memory add divisble by cache line size
static_assert(alignof(PacketSlot) == CACHE_LINE_SIZE,
              "PacketSlot must be cache-line aligned");
static_assert(sizeof(PacketSlot) == CACHE_LINE_SIZE,
              "PacketSlot must fit in a single cache line");

// release do everything till here and release, so buffer_ has the new item
// acquire dont peek without getting the value
template <typename T, size_t capacity> class RingBuffer {
  static_assert((capacity & (capacity - 1)) == 0,
                "Ring buffer capcaity should be power of 2");

public:
  RingBuffer() : buffer_(capacity) {};

  // returns upto max_batch and sets out_head to current head_
  size_t try_prepare_write_batch(size_t max_batch, size_t &out_head) {
    const size_t head = head_.load(memory_order_relaxed);
    size_t used = head - cached_tail_;
    if (capacity - used < max_batch) {
      cached_tail_ = tail_.load(memory_order_acquire);
      used = head - cached_tail_;
    }
    const size_t avail = capacity - used;
    if (avail == 0) {
      return 0;
    }
    out_head = head;
    return min(avail, max_batch);
  }

  T &slot_at(size_t idx) { return buffer_[idx & MASK]; }

  // producer funcs: get ptr to nexct slot
  T *try_prepare_write() {
    const size_t head = head_.load(memory_order_relaxed);
    if ((head - cached_tail_) >= capacity) {
      cached_tail_ = tail_.load(memory_order_acquire); //
      if ((head - cached_tail_) >= capacity) {
        return nullptr;
      }
    }

    return &buffer_[head & MASK];
  }

  // commit what was done in try_prepare_write()
  void commit_write() {
    const size_t head = head_.load(memory_order_relaxed);
    head_.store(head + 1, memory_order_release);
  }

  void commit_write_batch(size_t n) {
    const size_t head = head_.load(memory_order_relaxed);
    head_.store(head + n, memory_order_release);
  }

  // bool try_push(const T& item){
  //     const size_t head = head_.load(memory_order_relaxed);
  //     if (( head - cached_tail_)>= capacity){
  //         cached_tail_=tail_.load(memory_order_acquire);
  //         if ((head-cached_tail_)>= capacity){
  //             return false;
  //         }
  //     }
  //     buffer_[head & MASK]= item; // add item
  //     head_.store(head+1, memory_order_release); // +1 for next add, release
  //     so thing above can;t move down, meaning" i am done writing fully return
  //     true;
  // }

  // consumer func; peek pointer to next ready slot
  const T *try_peek_ptr() {
    const size_t tail = tail_.load(memory_order_relaxed);
    if (tail == cache_head_) {
      cache_head_ =
          head_.load(memory_order_acquire); // acquire so things below can't
                                            // move up, meaning" i can start
                                            // reading after seeing new head
      if (tail == cache_head_) {
        return nullptr;
      }
    }

    return &buffer_[tail & MASK]; // check next item
  }

  void consume() {
    const size_t tail = tail_.load(memory_order_relaxed);
    tail_.store(tail + 1, memory_order_release); // update tail, release =
                                                 // finish begore letting others
  }

private:
  static constexpr size_t MASK = capacity - 1;
  vector<T> buffer_{};
  alignas(CACHE_LINE_SIZE) atomic<size_t> head_{0};
  size_t cached_tail_{0};

  alignas(CACHE_LINE_SIZE) atomic<size_t> tail_{0};
  size_t cache_head_{0};
};

struct AppContext {
  RingBuffer<PacketSlot, POOL_SIZE> &ring;
  vector<uint64_t> &latencies;
  atomic<uint64_t> &ring_full_spins;
  uint16_t port_id;
};

// we get raw bytes hence
// input: raw buffer, udp port input, output ptr pointed at market place bytes ,
// output len
// summary: take raw frames, check all is good and put the payload ptr to the
// udp payload
static inline bool extract_udp_payload(rte_mbuf *m, uint16_t target_port,
                                       const uint8_t *&out_payload,
                                       uint16_t &out_len) {
  const uint16_t data_len = rte_pktmbuf_data_len(m);
  if (data_len <
      sizeof(rte_ether_hdr) + sizeof(rte_ipv4_hdr) + sizeof(rte_udp_hdr)) {
    return false;
  }

  // 1 check ethernet header = ipv4
  const auto *eth = rte_pktmbuf_mtod(m, const rte_ether_hdr *);
  if (eth->ether_type != rte_cpu_to_be_16(RTE_ETHER_TYPE_IPV4)) {
    return false;
  }

  // 2. ipv4 header = udp
  const auto *ip =
      rte_pktmbuf_mtod_offset(m, const rte_ipv4_hdr *, sizeof(rte_ether_hdr));
  if (ip->next_proto_id != IPPROTO_UDP) {
    return false;
  }
  const uint16_t ip_hdr_len = rte_ipv4_hdr_len(ip);
  const size_t udp_offset = sizeof(rte_ether_hdr) + ip_hdr_len;
  if (ip_hdr_len < sizeof(rte_ipv4_hdr) ||
      data_len < udp_offset + sizeof(rte_udp_hdr)) {
    return false;
  }

  // 3.udp header -> musbt be port 9000
  const auto *udp = rte_pktmbuf_mtod_offset(m, const rte_udp_hdr *, udp_offset);
  if (udp->dst_port != rte_cpu_to_be_16(target_port)) {
    return false;
  }

  const uint16_t udp_len = rte_be_to_cpu_16(udp->dgram_len);
  if (udp_len < sizeof(rte_udp_hdr)) {
    return false;
  }
  const uint16_t payload_len = udp_len - sizeof(rte_udp_hdr);
  const size_t payload_offset = udp_offset + sizeof(rte_udp_hdr);
  if (data_len < payload_offset + payload_len) {
    return false;
  }

  // pointer inside the dpdk buffer to the payload
  out_payload = rte_pktmbuf_mtod_offset(m, const uint8_t *, payload_offset);
  out_len = payload_len;
  return true;
}

static inline bool echo_udp_packet(uint16_t port_id, rte_mbuf *m,
                                   uint16_t target_port) {
  const uint8_t *payload = nullptr;
  uint16_t payload_len = 0;
  if (!extract_udp_payload(m, target_port, payload, payload_len)) {
    return false;
  }
  if (payload_len != sizeof(MarketPacket)) {
    return false;
  }

  // Validate MarketPacket header (same check as consumer)
  const auto *pkt = reinterpret_cast<const MarketPacket *>(payload);
  if (pkt->magic != PACKET_MAGIC || pkt->version != PACKET_VERSION) {
    return false;
  }

  // 1. Swap Ethernet MAC addresses (reply goes back to AWS VPC router MAC)
  auto *eth = rte_pktmbuf_mtod(m, rte_ether_hdr *);
  swap(eth->src_addr, eth->dst_addr);

  // 2. Swap IPv4 addresses & recompute IP header checksum
  auto *ip = rte_pktmbuf_mtod_offset(m, rte_ipv4_hdr *, sizeof(rte_ether_hdr));
  const uint16_t ip_hdr_len = rte_ipv4_hdr_len(ip);
  rte_be32_t tmp_ip = ip->src_addr;
  ip->src_addr = ip->dst_addr;
  ip->dst_addr = tmp_ip;
  ip->time_to_live = 64;
  ip->hdr_checksum = 0;
  ip->hdr_checksum = rte_ipv4_cksum(ip);

  // 3. Swap UDP ports & recompute UDP checksum
  auto *udp = rte_pktmbuf_mtod_offset(m, rte_udp_hdr *,
                                      sizeof(rte_ether_hdr) + ip_hdr_len);
  rte_be16_t tmp_port = udp->src_port;
  udp->src_port = udp->dst_port;
  udp->dst_port = tmp_port;
  udp->dgram_cksum = 0;
  udp->dgram_cksum = rte_ipv4_udptcp_cksum(ip, udp);
  // 4. Clear stale RX flags and transmit directly from the same mbuf
  m->ol_flags = 0;
  const uint16_t sent = rte_eth_tx_burst(port_id, 0, &m, 1);
  return sent == 1; // If true, DPDK TX now owns & frees 'm' automatically
}

// configure the secondary ENA NIC with 1 rx queue(connect rx queue in user
// space to nix ), add to our hugepage buffer pool and receives packets
static bool init_dpdk_port(uint16_t port_id, rte_mempool *mbuf_pool) {
  rte_eth_conf port_conf{}; // ENA safe default

  uint16_t nb_rxd = RX_RING_SIZE;
  uint16_t nb_txd = TX_RING_SIZE;
  if (rte_eth_dev_configure(port_id, 1, 1, &port_conf) < 0) {
    cerr << "rte_eth_dev_configure failed\n";
    return false;
  }
  // adjust ena nic's limits
  if (rte_eth_dev_adjust_nb_rx_tx_desc(port_id, &nb_rxd, &nb_txd) < 0) {
    cerr << "rte_eth_dev_adjust_nb_rx_tx_desc failed\n";
    return false;
  }

  const int socket_id = rte_eth_dev_socket_id(port_id);
  if (rte_eth_rx_queue_setup(port_id, 0, nb_rxd, socket_id, nullptr,
                             mbuf_pool) < 0) {
    cerr << "rte_eth_rx_queue_setup failed\n";
    return false;
  }

  // setup simple tx
  if (rte_eth_tx_queue_setup(port_id, 0, nb_txd, socket_id, nullptr) < 0) {
    cerr << "rte_eth_tx_queue_setup failed\n";
    return false;
  }

  // start the NIC
  if (rte_eth_dev_start(port_id) < 0) {
    cerr << "rte_eth_dev_start failed\n";
    return false;
  }

  // print mac address of NIC
  rte_ether_addr mac{};
  rte_eth_macaddr_get(port_id, &mac);
  printf("DPDK port %u started | MAC %02x:%02x:%02x:%02x:%02x:%02x | listening "
         "UDP:%u\n",
         port_id, mac.addr_bytes[0], mac.addr_bytes[1], mac.addr_bytes[2],
         mac.addr_bytes[3], mac.addr_bytes[4], mac.addr_bytes[5], LISTEN_PORT);
  return true;
}

// pool NIC, batch 32 packets, copiers the MarketPacket to ringbufer,
// returns the buffer back
static int producer_main(void *arg) {
  auto *ctx = static_cast<AppContext *>(arg);
  array<rte_mbuf *, BURST_SIZE> rx_bufs{};

  while (g_running.load(memory_order_relaxed)) {
    // get 32 packets from nic mem, no sys call
    const uint16_t nb_rx =
        rte_eth_rx_burst(ctx->port_id, 0, rx_bufs.data(), BURST_SIZE);
    if (nb_rx == 0) {
      continue;
    }
    if constexpr (ECHO_MODE) {
      for (uint16_t i = 0; i < nb_rx; ++i) {
        if (!echo_udp_packet(ctx->port_id, rx_bufs[i], LISTEN_PORT)) {
          rte_pktmbuf_free(rx_bufs[i]); // Only free if TX didn't take ownership
        }
      }
      continue;
    }

    const uint64_t ts = now_ns();
    uint16_t processed = 0;
    while (processed < nb_rx) {
      size_t head = 0;
      size_t space = 0;
      while ((space = ctx->ring.try_prepare_write_batch(nb_rx - processed,
                                                        head)) == 0) {
        if (!g_running.load(memory_order_relaxed)) {
          rte_pktmbuf_free_bulk(rx_bufs.data(), nb_rx);
          return 0;
        }
        ctx->ring_full_spins.fetch_add(1, memory_order_relaxed);
        cpu_relax();
      }

      size_t written = 0;
      for (size_t i = 0; i < space && processed < nb_rx; ++i, ++processed) {
        const uint8_t *payload = nullptr;
        uint16_t payload_len = 0;

        if (!extract_udp_payload(rx_bufs[processed], LISTEN_PORT, payload,
                                 payload_len)) {
          continue;
        }

        PacketSlot &slot = ctx->ring.slot_at(head + written);
        if (payload_len == sizeof(MarketPacket)) {
          memcpy(&slot.pkt, payload, sizeof(MarketPacket));
        }
        slot.pkt.recv_ts = ts;
        slot.pkt.recv_len = static_cast<int32_t>(payload_len);
        ++written;
      }

      if (written > 0) {
        ctx->ring.commit_write_batch(written);
      }
    }
    rte_pktmbuf_free_bulk(rx_bufs.data(), nb_rx);
  }
  return 0;
}

static int consumer_main(void *arg) {
  auto *ctx = static_cast<AppContext *>(arg);

  uint64_t count = 0;
  uint64_t start = 0;
  uint64_t gaps = 0;
  uint64_t corrupted = 0;
  uint64_t expected_seq = 1;
  uint64_t total_internal_lat_ns = 0;
  uint64_t total_e2e_lat_ns = 0;
  uint64_t out_of_order = 0;
  while (g_running.load(memory_order_relaxed)) {
    const PacketSlot *slot = ctx->ring.try_peek_ptr();
    if (!slot) {
      continue;
    }
    const MarketPacket &pkt = slot->pkt;
    bool done = false;

    if (pkt.recv_len != static_cast<int32_t>(sizeof(MarketPacket)) ||
        pkt.magic != PACKET_MAGIC || pkt.version != PACKET_VERSION) {
      ++corrupted;
    } else {
      const uint64_t parsed_ts = now_ns();
      ++count;
      if (count == 1) {
        start = parsed_ts;
      }

      if (pkt.seq < expected_seq) {
        ++out_of_order; // Late / reordered packet; don't rewind expected_seq
      } else {
        gaps += (pkt.seq - expected_seq);
        expected_seq = pkt.seq + 1;
      }

      const uint64_t internal_lat = parsed_ts - pkt.recv_ts;
      const uint64_t e2e_lat = parsed_ts - pkt.timestamp_ns;
      total_internal_lat_ns += internal_lat;
      total_e2e_lat_ns += e2e_lat;
      if (count <= ctx->latencies.size()) {
        ctx->latencies[count - 1] = internal_lat;
      }

      if (pkt.seq >= 5000000) {
        const uint64_t total_ns = parsed_ts - start;
        const double inter_pkt_ns =
            (count > 1) ? static_cast<double>(total_ns) / (count - 1) : 0.0;
        const double avg_internal_ns =
            static_cast<double>(total_internal_lat_ns) / count;
        const double avg_e2e_ns = static_cast<double>(total_e2e_lat_ns) / count;

        const size_t n = min<size_t>(count, ctx->latencies.size());
        sort(ctx->latencies.begin(), ctx->latencies.begin() + n);
        const uint64_t p50_ns = ctx->latencies[(n - 1) * 50 / 100];
        const uint64_t p99_ns = ctx->latencies[(n - 1) * 99 / 100];
        const uint64_t p999_ns = ctx->latencies[(n - 1) * 999 / 1000];
        const uint64_t max_ns = ctx->latencies[n - 1];

        cout << "received: " << count << " | gaps: " << gaps
             << " | out_of_order: " << out_of_order
             << " | corrupted: " << corrupted << " | ring_full_spins: "
             << ctx->ring_full_spins.load(memory_order_relaxed)
             << " | inter_pkt_ns: " << inter_pkt_ns
             << " | avg_internal_lat_ns: " << avg_internal_ns
             << " | p50_ns: " << p50_ns << " | p99_ns: " << p99_ns
             << " | p99.9_ns: " << p999_ns << " | max_ns: " << max_ns
             << " | avg_e2e_lat_ns(invalid/ignore): " << avg_e2e_ns << "\n";
        done = true;
      }
    }

    ctx->ring.consume();
    if (done) {
      g_running.store(false, memory_order_relaxed);
      break;
    }
  }
  return 0;
}
int main(int argc, char **argv) {
  signal(SIGINT, handle_signal);
  signal(SIGTERM, handle_signal);

  // 1. boot dpdk
  if (rte_eal_init(argc, argv) < 0) {
    cerr << "Failed to init DPDK\n";
    return 1;
  }
  if (rte_eth_dev_count_avail() == 0) {
    cerr << "No DPDK Ethernet ports found ";
    rte_eal_cleanup();
    return 1;
  }

  // picj the 2 cores
  unsigned prod_lcore = RTE_MAX_LCORE;
  unsigned cons_lcore = RTE_MAX_LCORE;
  unsigned lcore_id = 0;
  RTE_LCORE_FOREACH_WORKER(lcore_id) {
    if (prod_lcore == RTE_MAX_LCORE) {
      prod_lcore = lcore_id;
    } else if (cons_lcore == RTE_MAX_LCORE) {
      cons_lcore = lcore_id;
      break;
    }
  }
  if (prod_lcore == RTE_MAX_LCORE || cons_lcore == RTE_MAX_LCORE) {
    cerr << "Need at least 3 lcores (e.g., pass -l 0,1,2 --main-lcore 0)\n";
    rte_eal_cleanup();
    return 1;
  }

  // allocate hugepage memory pool for nic packets
  rte_mempool *mbuf_pool =
      rte_pktmbuf_pool_create("MBUF_POOL", NUM_MBUFS, MBUF_CACHE_SIZE, 0,
                              RTE_MBUF_DEFAULT_BUF_SIZE, rte_socket_id());
  if (!mbuf_pool) {
    cerr << "Failed to create mbuf pool\n";
    rte_eal_cleanup();
    return 1;
  }

  // start first dpdk port
  const uint16_t port_id = rte_eth_find_next(0);
  if (!init_dpdk_port(port_id, mbuf_pool)) {
    rte_eal_cleanup();
    return 1;
  }
  // setup exiisting ring buffer
  RingBuffer<PacketSlot, POOL_SIZE> ring;
  constexpr size_t MAX_SAMPLES = 5'000'000;
  vector<uint64_t> latencies(MAX_SAMPLES, 0);
  atomic<uint64_t> ring_full_spins{0};

  AppContext ctx{ring, latencies, ring_full_spins, port_id};
  // lauch producer and consumer
  rte_eal_remote_launch(producer_main, &ctx, prod_lcore);
  rte_eal_remote_launch(consumer_main, &ctx, cons_lcore);
  rte_eal_mp_wait_lcore();

  // cleanup
  rte_eth_dev_stop(port_id);
  rte_eth_dev_close(port_id);
  rte_eal_cleanup();
  return 0;
}
