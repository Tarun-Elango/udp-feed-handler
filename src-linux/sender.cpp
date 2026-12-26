#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include "packet.hpp"
#include <cstdint>
#include <iostream>

using namespace std;
int main(){
  
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock <0){
        std::cerr << "Failed to create socket\n";
        return 1;
    }
    int sndbuf = 4 * 1024 * 1024; // 4 MB
    if (setsockopt(sock, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf)) < 0) {
        perror("setsockopt SO_SNDBUF");
    }   

    sockaddr_in dest{};
    dest.sin_family = AF_INET;
    dest.sin_port = htons(9000);
    inet_pton(AF_INET, "172.31.33.173", &dest.sin_addr);

    constexpr uint64_t NUM_PACKETS = 5000000;

    // send 5 times
    for (uint64_t i = 1; i<=NUM_PACKETS; ++i){
        MarketPacket pkt{};
        pkt.seq = i;
        pkt.timestamp_ns = now_ns();
        pkt.price = 100.0 + static_cast<double>(i)*0.25;
        pkt.magic = PACKET_MAGIC;
        pkt.symbol_id = static_cast<uint32_t>(i%10);
        pkt.qty = static_cast<uint32_t>(i*10);
        pkt.msg_type = static_cast<uint16_t>(MsgType::Trade);
        pkt.version = PACKET_VERSION;
        pkt.side = (i%2==0)?'B':'S';
      
        ssize_t bytes = sendto(
            sock, &pkt, sizeof(pkt), 0, 
            reinterpret_cast<const sockaddr*>(&dest), sizeof(dest)
        ); // send to dest addr, 

        if (bytes<0) {
            cerr<<"error sending data"<<endl;
        }
    }

    close(sock);
    return 0;
}
