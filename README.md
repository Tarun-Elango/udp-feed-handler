## udp feed handler

objective:
receive data over udp, parse it with low  latency

implemented

- udp sender and receiver
- 64 byte packet with cacheline/memory aligned for zero copy casting
- buffer pool to receive date 4096 slots (cache line aligned, prevent false sharing)
- ring buffer with head and tail in separate cacheline, prevent false sharing
- two threads, so we can process without blocking when receiving
