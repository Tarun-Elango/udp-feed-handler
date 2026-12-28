## udp feed handler

objective:
receive data packets over udp, parse it with low latency

implemented

- udp sender and receiver
- 64 byte packet with cacheline/memory aligned for zero copy casting
- buffer pool to receive date 4096 slots (cache line aligned, prevent false sharing)
- ring buffer with head and tail in separate cacheline, prevent false sharing
- two threads, so we can process without blocking when receiving
- cached head/tail in ringbuffer (rigtorp trick) to reduce cross share misses
- tested on two sepearate instances  
- include packets direclty inside the ringbuffer
- cpu core pinning
- batched udp receive
- dpdk on ec2 instances (c7g.xlarge), hooked nic directly to user space with hugepages, producer pools it directly and parses frame before moving it to the ring buffer 


5M burst test: 0 drops, ~630k packets per sec
internal latency (producer to ring to consumer): p50 340ns, p99 697ns, p99.9 1.05us
ping pong test (sender to producer nic back to sender): 0 drops, p50 30.0us, p99 44.1us, p99.9 52.9us
