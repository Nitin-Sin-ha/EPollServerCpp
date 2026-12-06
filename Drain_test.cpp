#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <stdio.h>
#include <string>
#include <iostream>

int main(){

    //create a socket assign it to fd
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    //create connection address
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(8081);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    //set timeout
    timeval tv{};
    tv.tv_sec = 2;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    //connect
    if(connect(fd, (sockaddr*)&addr, sizeof(addr)) < 0){
        perror("connect");
    }
    else{
        std::cout<<"connected"<<std::endl;
    }

    //create 3000 bytes message
    std::string msg(3000,'a');

    //send these bytes
    ssize_t n = send(fd, msg.data(), msg.size(), 0);
    if(n < 0){
        perror("send");
    }
    else{
        std::cout<<"No of bytes sent : "<<n<<std::endl;
    }
    

    std::string received;
    char buf[1024];

    //get the echoed back data
    while(received.size() < msg.size()){
        ssize_t rn = recv(fd, buf, sizeof(buf), 0);

        if(rn == 0){
            std::cout<<"ConnectionClosed :: bytes recieved : "<<received.size()<<std::endl;
            return 1;
        }

        else if(rn < 0){
            if(errno == EINTR) continue;

            else if(errno == EAGAIN || errno == EWOULDBLOCK){
                std::cout<<"Timeout :: bytes recieved : "<<received.size()<<std::endl;
                return 1;
            }

            else{
                perror("recv");
                std::cout<<"Error :: bytes recieved : "<<received.size()<<std::endl;
                return 1;
            }
        }

        else{
            received.append(buf,rn);
        }
    }

    if (received == msg) std::cout<<"PASS\n";
    else  std::cout<<"FAIL\n";

    return 0;

}

