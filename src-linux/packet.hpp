#pragma once

#include <cstdint>
#include <ctime>
#include <type_traits>

inline void cpu_relax() {
#if defined(__aarch64__) || defined(__arm64__)
    asm volatile("yield" ::: "memory");
#else
    asm volatile("pause" ::: "memory");
#endif
}

constexpr uint32_t PACKET_MAGIC = 0x4D4B5450; //"MKTP"
constexpr uint16_t PACKET_VERSION = 1;

enum class MsgType : uint16_t {
  Trade = 1,
  Quote = 2,
};
struct alignas(64) MarketPacket { // place each obj at place divisble by 64
  uint64_t seq;
  uint64_t timestamp_ns;
  double price;
  uint32_t magic;
  uint32_t symbol_id;
  uint32_t qty;
  uint16_t msg_type;
  u_int16_t version;
  u_int8_t side;        // b or s
  uint8_t pad[7];
  uint64_t recv_ts;
  int32_t recv_len;
  uint8_t reserved[4]; // mostly for padding to fill 64 bytes
};

static_assert(sizeof(MarketPacket) == 64,
              "MarketPacket must be exactly 64 bytes");
static_assert(std::is_trivially_copyable_v<MarketPacket>,
              "MarketPacket must be trivially copyable for zero copy casting");

inline uint64_t now_ns() {
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

inline void busy_wait_until(uint64_t target_ns) {
    while (now_ns() < target_ns) {
        cpu_relax();
    }
}
