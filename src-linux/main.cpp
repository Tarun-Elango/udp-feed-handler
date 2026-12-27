#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <time.h>
#include <unistd.h>
#include <vector>
#include "packet.hpp"
#include <pthread.h>
#include <sched.h>
#include <cstdio>

static void pin_thread_to_core(int core_id) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
    if (rc != 0) {
      std::cerr << "Failed to pin thread to core " << core_id << ": " << rc << "\n";
    }
}
using namespace std;
// linux
// g++ -std=c++20 -O3 -march=native -pthread -Wall -Wextra src-linux/main.cpp -o handler
// dpdk 
// bench full burst + occational burst 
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
template <typename T, size_t capacity>
class RingBuffer {
    static_assert( (capacity & (capacity - 1))==0,
                    "Ring buffer capcaity should be power of 2");
    public:
        RingBuffer(): buffer_(capacity){};

        // returns upto max_batch and sets out_head to current head_
        size_t try_prepare_write_batch(size_t max_batch, size_t& out_head){
            const size_t head = head_.load(memory_order_relaxed);
            size_t used = head - cached_tail_;
            if (capacity - used < max_batch){
                cached_tail_ = tail_.load(memory_order_acquire);
                used = head - cached_tail_;
            }
            const size_t avail = capacity - used ;
            if (avail == 0){
                return 0;
            }
            out_head = head;
            return min(avail, max_batch);
        }

        T& slot_at(size_t idx){
            return buffer_[idx & MASK];
        }

        // producer funcs: get ptr to nexct slot
        T* try_prepare_write(){
            const size_t head = head_.load(memory_order_relaxed);
            if ((head-cached_tail_)>= capacity){
                cached_tail_ = tail_.load(memory_order_acquire); // 
                if ((head-cached_tail_)>=capacity){
                    return nullptr;
                }
            }
            
            return &buffer_[head & MASK];
        }

        // commit what was done in try_prepare_write()
        void commit_write(){
            const size_t head = head_.load(memory_order_relaxed);
            head_.store(head+1, memory_order_release);
        } 
        
        void commit_write_batch(size_t n){
            const size_t head = head_.load(memory_order_relaxed);
            head_.store(head+n, memory_order_release);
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
        //     head_.store(head+1, memory_order_release); // +1 for next add, release so thing above can;t move down, meaning" i am done writing fully
        //     return true;
        // }
        
        // consumer func; peek pointer to next ready slot
        const T* try_peek_ptr() {
            const size_t tail = tail_.load(memory_order_relaxed); 
            if (tail == cache_head_){
                cache_head_ = head_.load(memory_order_acquire); // acquire so things below can't move up, meaning" i can start reading after seeing new head
                if (tail == cache_head_){
                    return nullptr;
                }
            }

            return  &buffer_[tail & MASK]; // check next item

        }

        void consume(){
            const size_t tail = tail_.load(memory_order_relaxed);
            tail_.store(tail+1, memory_order_release); // update tail, release = finish begore letting others
        }

    private:
        static constexpr size_t MASK = capacity -1;
        vector<T> buffer_{};
        alignas(CACHE_LINE_SIZE) atomic<size_t> head_{0};
        size_t cached_tail_{0};

        alignas(CACHE_LINE_SIZE) atomic<size_t> tail_{0};
        size_t cache_head_{0};
};


// class BufferPool {
// public:
//     explicit BufferPool(size_t num_slots): slots_(num_slots){
//         // touch all
//         for (auto &slot: slots_){
//             slot.len = 0;
//             slot.data[0]= byte{0};
//         }        
//     }
//     size_t size() const {
//         return slots_.size();
//     }
//     //note operator[] allows class to have obj[input] functionality

//     // returned ref can be modified
//     PacketSlot& operator[](size_t idx) {
//         return slots_[idx];
//     }
//     // read only 
//     const  PacketSlot& operator[](size_t idx) const {
//         return slots_[idx];
//     }
// private:
//     vector<PacketSlot> slots_;
// };

int main() {
    // BufferPool pool(POOL_SIZE);
    // RingBuffer<uint32_t, POOL_SIZE> ring;
    RingBuffer<PacketSlot, POOL_SIZE> ring;
    constexpr size_t MAX_SAMPLES = 5'000'000;
    vector<uint64_t> latencies(MAX_SAMPLES, 0);

  // create udp socket
  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    cerr << "Failed to create socket";
    return 1;
  }

  //socket timeout
  timeval tv{};
  tv.tv_sec = 0;
  tv.tv_usec = 100'000; //100ms
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

  // increase kernel udp receiver buffer
  int rcvbuf = 4*1024*1024; // 4MB
  setsockopt(sock, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));

  int busy_poll_us = 50;
  if (setsockopt(sock, SOL_SOCKET, SO_BUSY_POLL, &busy_poll_us, sizeof(busy_poll_us))<0){
    perror("setsockopt SO_BUSY_POLL");
  }
 #ifdef SO_PREFER_BUSY_POLL
    int prefer_busy_poll = 1;
    if (setsockopt(sock, SOL_SOCKET, SO_PREFER_BUSY_POLL, &prefer_busy_poll, sizeof(prefer_busy_poll)) < 0) {
    perror("setsockopt SO_PREFER_BUSY_POLL");
    }
#endif
  
  // bind to localhost: 9000
  sockaddr_in addr{}; // ipv4 socket addr struct
  addr.sin_family = AF_INET;
  addr.sin_port = htons(9000); // host to net
  addr.sin_addr.s_addr =
  htonl(INADDR_ANY); // hot to net long, loopback to 127.0.0.1

  // bind socket addr to socket
  if (::bind(sock, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0) {
    cerr << "failed to bind socket";
    return 1;
  }

  cout << "listening on 127.0.0.1:9000..."<< ", with packet size = "<<sizeof(MarketPacket) << endl;
  
  // 64 byte raw buffer on stack, with memory address matching market packet alignment
  // alignas(MarketPacket) byte raw_buffer[sizeof(MarketPacket)];

  atomic<bool> running{true};
  atomic<uint64_t> ring_full_sings{0};

  thread producer([&]{
      pin_thread_to_core(1);

      constexpr size_t BATCH_SIZE = 16;
      array<mmsghdr, BATCH_SIZE> msgs{}; // answers how many bytes to put here 
      array<iovec, BATCH_SIZE> iovs{};// answers : where to put packet, and cap

    for (size_t i =0; i< BATCH_SIZE;++i){
           msgs[i].msg_hdr.msg_iov = &iovs[i];
        msgs[i].msg_hdr.msg_iovlen = 1;
    }

     // waiting
     while (running.load(memory_order_relaxed)){
        size_t head = 0;
        size_t batch = 0;

        while((batch = ring.try_prepare_write_batch(BATCH_SIZE, head))==0){
           if (!running.load(memory_order_relaxed)){
                return;
            }
            ring_full_sings.fetch_add(1, memory_order_relaxed);
            cpu_relax(); 
        }

        for (size_t i = 0; i <batch; ++i) {
             iovs[i].iov_base = &ring.slot_at(head + i).pkt;
            iovs[i].iov_len = sizeof(MarketPacket);
            msgs[i].msg_hdr.msg_flags = 0;
            msgs[i].msg_len = 0;
        }

        const int n = recvmmsg(sock, msgs.data(), static_cast<unsigned>(batch),
            MSG_WAITFORONE, nullptr);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
                continue; // head_ didn't advance, retry
            }
            running.store(false, memory_order_relaxed);
            break;
        }
        if (n == 0) {
            continue;
        }   
        
        const uint64_t ts = now_ns();
        for (int i = 0; i <n; ++i){
            PacketSlot& slot = ring.slot_at(head + static_cast<size_t>(i));
            slot.pkt.recv_ts = ts;
            slot.pkt.recv_len = static_cast<int32_t>(msgs[i].msg_len); 
        }
        ring.commit_write_batch(static_cast<size_t>(n));
        // PacketSlot* slot = nullptr;
        // while(!(slot = ring.try_prepare_write())){
        //     if (!running.load(memory_order_relaxed)){
        //         return;
        //     }
        //     ring_full_sings.fetch_add(1, memory_order_relaxed);
        //     cpu_relax();
        // }
        // const ssize_t n = recvfrom(sock, &slot->pkt, sizeof(MarketPacket), 0, nullptr, nullptr);
        // if (n<0){
        //     if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
        //           continue; // head_ didn't advance, next iteration reuses same slot
        //       }
        //       break;
        // }
        // slot->pkt.recv_ts = now_ns();
        // slot->pkt.recv_len = static_cast<int32_t>(n);
        // ring.commit_write();
    }
  });

  thread consumer([&]{

    pin_thread_to_core(2);
    uint64_t count = 0;
    uint64_t start = 0;
    uint64_t gaps = 0;
    uint64_t corrupted = 0;
    uint64_t expected_seq = 1; 
    uint64_t total_internal_lat_ns = 0; // recvfrom -> parsed
    uint64_t total_e2e_lat_ns = 0;      // sender   -> parsed

    while(running.load(memory_order_relaxed)){
        const PacketSlot* slot = ring.try_peek_ptr();
        if (!slot){
            // cpu_relax();
            continue;
        }
        const MarketPacket& pkt = slot->pkt;
        bool done = false;
        if (pkt.recv_len != static_cast<int32_t>(sizeof(MarketPacket)) ||
              pkt.magic != PACKET_MAGIC || pkt.version != PACKET_VERSION) {
            ++corrupted;
        }else{
           
            const uint64_t parsed_ts = now_ns();
            ++count;
            if (count == 1) {
                
            start = parsed_ts;
            } 

            if (pkt.seq > expected_seq){
                gaps += (pkt.seq - expected_seq);
            }
            expected_seq = pkt.seq +1;
            const uint64_t internal_lat = parsed_ts - pkt.recv_ts;
            const uint64_t e2e_lat = parsed_ts - pkt.timestamp_ns;
            total_internal_lat_ns += internal_lat;
            total_e2e_lat_ns += e2e_lat;
            if (count <= latencies.size()) {
                latencies[count - 1] = internal_lat;
            }

            if (pkt.seq >= 5000000) {
                const uint64_t total_ns = parsed_ts - start;
                const double inter_pkt_ns =
                    (count > 1) ? static_cast<double>(total_ns) / (count - 1) : 0.0;
                const double avg_internal_ns =
                    static_cast<double>(total_internal_lat_ns) / count;
                const double avg_e2e_ns =
                    static_cast<double>(total_e2e_lat_ns) / count;

                const size_t n = min<size_t>(count, latencies.size());
                sort(latencies.begin(), latencies.begin() + n);
                const uint64_t p50_ns  = latencies[(n - 1) * 50 / 100];
                const uint64_t p99_ns  = latencies[(n - 1) * 99 / 100];
                const uint64_t p999_ns = latencies[(n - 1) * 999 / 1000];
                const uint64_t max_ns  = latencies[n - 1];

                cout << "received: " << count
                        << " | gaps: " << gaps
                        << " | corrupted: " << corrupted
                        << " | ring_full_spins: " << ring_full_sings.load(memory_order_relaxed)
                        << " | inter_pkt_ns: " << inter_pkt_ns
                        << " | avg_internal_lat_ns: " << avg_internal_ns
                        << " | p50_ns: " << p50_ns
                        << " | p99_ns: " << p99_ns
                        << " | p99.9_ns: " << p999_ns
                        << " | max_ns: " << max_ns
                        << " | avg_e2e_lat_ns(invalid/ignore): " << avg_e2e_ns << "\n";
                done = true;
            }
            
        }

            ring.consume();
            if (done){
                running.store(false, memory_order_relaxed);
                break;
            }
        }
  });

  producer.join();
  consumer.join();

  close(sock);
  return 0;
}
