#include <stdexcept>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <fcntl.h>
#include <iostream>
#include<unordered_map>
#include<vector>
#include<sys/signal.h>

using namespace std;

void HandleError(const char *s, bool bExit){
    perror(s);
    if(bExit) exit(1);
}

enum WriteState{
    COMPLETE = 1,
    PARTIAL = 2,
    ERROR = 3
};

void SetListening(bool &bListeningActive, int ePollFd, int listeningSocket, epoll_event *event){
    if(bListeningActive) return;
    if(epoll_ctl(ePollFd,EPOLL_CTL_ADD,listeningSocket,event) < 0){
        perror("epoll_ctl");
        return;
    }
    bListeningActive = true;
    std::cout<<"Listening active now"<<std::endl;
    return;
}


WriteState FlushWrite(int epollFd, int clientFd, unordered_map<int,vector<uint8_t>>&clientWriteBuffer, unordered_map<int, time_t>&lastActivityTimeStamp){
    
    int currentBufferSize = (int)clientWriteBuffer[clientFd].size();
    ssize_t n = write(clientFd, clientWriteBuffer[clientFd].data(), (size_t)currentBufferSize);
    cout<<"entered Flush Write with n = "<<n<<endl;

    

    if(n < 0){
        if(errno == EAGAIN || errno == EWOULDBLOCK){
            return WriteState::PARTIAL;
        }
        return WriteState::ERROR;
    }
    lastActivityTimeStamp[clientFd] = time(NULL);
    if(currentBufferSize == (int)n){
        cout<<"emptied from FlushWrite()"<<endl;
        clientWriteBuffer.erase(clientFd);
        epoll_event flushWriteCompleteEvent{};
        flushWriteCompleteEvent.data.fd = clientFd;
        flushWriteCompleteEvent.events = EPOLLIN | EPOLLET;
        epoll_ctl(epollFd,EPOLL_CTL_MOD,clientFd,&flushWriteCompleteEvent);
        return WriteState::COMPLETE;
    }
    
    clientWriteBuffer[clientFd].erase(clientWriteBuffer[clientFd].begin(),clientWriteBuffer[clientFd].begin()+(int)n);
    return WriteState::PARTIAL;
    
}

int SetListeningSocket(){

    int listeningSocket = socket(AF_INET,SOCK_STREAM, 0);

    if(listeningSocket < 0){
        const char * s = "socket() failed";
        HandleError(s,true);
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(8081);
    address.sin_addr.s_addr = INADDR_ANY;

    int opt = 1;
    setsockopt(listeningSocket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    if(bind(listeningSocket,(struct sockaddr*)&address, sizeof(address)) < 0){
        close(listeningSocket);
        const char * s = "Bind() failed";
        HandleError(s,true);
    }else{
        std::cout<<"Bind() succesful"<<std::endl;
    }

    const int backlog = 128;

    if(listen(listeningSocket,backlog) < 0){
        close(listeningSocket);
        const char * s = "Listen() failed";
        HandleError(s,true);
    }else{
        std::cout<<"listening......8080"<<std::endl;
    }

    return listeningSocket;
}

int SetEpollInstance(int &listeningSocket){
    int ePollFd = epoll_create1(0);

    if(ePollFd < 0){
        const char * s ="epoll_create1() failed";
        HandleError(s,true);
    }

    int flags = fcntl(listeningSocket, F_GETFL, 0);

    if(flags < 0){
        const char * s = "fcntl F_GETFL";
        HandleError(s,true);
    }
    if(fcntl(listeningSocket, F_SETFL, flags | O_NONBLOCK) < 0){
        const char * s = "fcntl F_SETFL";
        HandleError(s,true);
    }

    return ePollFd;
}

void RemoveIdleClients(int ePollFd, unordered_map<int,vector<uint8_t>>&writeBuffer, unordered_map<int,time_t>&lastActivityTimeStamp)
{
    const int IDLE_THRESHOLD = 30; // seconds
    time_t now = time(nullptr);
    for(auto it = lastActivityTimeStamp.begin(); it != lastActivityTimeStamp.end(); )
    {
        if(now - it->second > IDLE_THRESHOLD)
        {
            int fd = it->first;
            epoll_ctl(ePollFd, EPOLL_CTL_DEL, fd, NULL);
            close(fd);
            writeBuffer.erase(fd);
            it = lastActivityTimeStamp.erase(it); 
            cout << "Idle client closed: " << fd << endl;
        } 
        else 
        {
            ++it;
        }
    }
}

void ActivateListenForEpollOut(int EPollFd, int clientFd, unordered_map<int,vector<uint8_t>>writeBuffer, int writeBufferOffset, char * buffer, int totalDataSize){
    epoll_event EpollOutListener{};
    EpollOutListener.data.fd = clientFd;
    EpollOutListener.events = EPOLLIN | EPOLLOUT | EPOLLET;

    if(epoll_ctl(EPollFd, EPOLL_CTL_MOD, clientFd,&EpollOutListener) < 0){
       perror("epoll_ctl MOD EPOLLOUT");
    }
    writeBuffer[clientFd].insert(writeBuffer[clientFd].end(),buffer+writeBufferOffset,buffer+totalDataSize);
    return;
}


int main(){

    int listeningSocket = SetListeningSocket();
    

    int ePollFd = SetEpollInstance(listeningSocket);

    bool bListeningActive = true;

    signal(SIGPIPE, SIG_IGN);

    epoll_event event{};

    event.events = EPOLLIN | EPOLLET;
    event.data.fd = listeningSocket;

    if(epoll_ctl(ePollFd,EPOLL_CTL_ADD,listeningSocket,&event) < 0){
        perror("epoll_ctl");
        exit(1);
    }

    unordered_map<int,vector<uint8_t>>writeBuffer;
    unordered_map<int, time_t> lastActivityTimeStamp;

    const int MAX_EVENTS = 64;
    epoll_event events[MAX_EVENTS];

    while(true){
        const int BLOCK_TIME = 5000;//5 seconds
        int EventSize = epoll_wait(ePollFd, events, MAX_EVENTS, BLOCK_TIME);

        printf("epoll_wait returned %d events\n", EventSize);
        for(int j = 0; j < EventSize; j++){
            printf("  fd=%d events=0x%x\n", events[j].data.fd, events[j].events);
        }

        if(EventSize < 0){
            if(errno == EINTR) continue;
            perror("epoll_wait()");
            break;
        }

        for(int i = 0; i < EventSize; i++){

            if(events[i].events & (EPOLLHUP | EPOLLERR)){
                epoll_ctl(ePollFd, EPOLL_CTL_DEL, events[i].data.fd, NULL);
                std::cout<<"Client Closed abruptly "<<events[i].data.fd<<std::endl;
                writeBuffer.erase(events[i].data.fd);
                lastActivityTimeStamp.erase(events[i].data.fd);
                SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                close(events[i].data.fd);
            }
            
            else if(events[i].data.fd == listeningSocket){
                while(true){
                    sockaddr_in clientAddr{};
                    socklen_t clientAddrLen = sizeof(clientAddr);
                    
                    int clientFd = accept(listeningSocket, (sockaddr*)&clientAddr, &clientAddrLen);
                    
                    if(clientFd < 0){
                        printf("errno=%d (%s)\n", errno, strerror(errno));
                        if(errno == EMFILE){
                            if(epoll_ctl(ePollFd,EPOLL_CTL_DEL,listeningSocket,NULL)< 0){
                                perror("epoll_ctl - accept");
                                break;
                            }
                            bListeningActive = false;
                            std::cout<<"accept failed due to EMFILE"<<std::endl;
                            break;
                        }
                        if(errno == EAGAIN || errno == EWOULDBLOCK){
                            break;
                        }
                        perror("accept");
                        break;
                    }else{
                        std::cout<<"Client connected successfully"<<std::endl;
                        lastActivityTimeStamp[clientFd] = time(NULL);
                    }

                    int clientFdFlag = fcntl(clientFd, F_GETFL,0);
                    if(clientFdFlag < 0){
                        perror("fcntl F_GETFL");
                        close(clientFd);
                        writeBuffer.erase(clientFd);
                        lastActivityTimeStamp.erase(clientFd);
                        SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                        continue;
                    }
                    if(fcntl(clientFd, F_SETFL, clientFdFlag | O_NONBLOCK) < 0){
                        perror("fcntl F_SETFL");
                        close(clientFd);
                        writeBuffer.erase(clientFd);
                        lastActivityTimeStamp.erase(clientFd);
                        SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                        continue;
                    }

                    epoll_event clientEvent{};
                    clientEvent.events = EPOLLIN | EPOLLET;
                    clientEvent.data.fd = clientFd;

                    if(epoll_ctl(ePollFd,EPOLL_CTL_ADD,clientFd,&clientEvent) < 0){
                        perror("epoll_ctl");
                        close(clientFd);
                        writeBuffer.erase(clientFd);
                        lastActivityTimeStamp.erase(clientFd);
                        SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                        continue;
                    }
                }
            }

            else if(events[i].events & EPOLLOUT){
                cout<<"EPOLLOUT triggered"<<endl;
                int clientFd = events[i].data.fd;
                WriteState writeState = FlushWrite(ePollFd,clientFd, writeBuffer,lastActivityTimeStamp);
                if(writeState == WriteState::COMPLETE){
                    cout<<"write buffer emptied"<<endl;
                    continue;
                }
                if(writeState == WriteState::PARTIAL){
                    cout<<"Partial write completed"<<endl;
                    continue;
                }
                if(writeState == WriteState::ERROR){
                    perror("write()");
                    close(clientFd);
                    writeBuffer.erase(clientFd);
                    lastActivityTimeStamp.erase(clientFd);
                    SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                }
            }
            else if(events[i].events & EPOLLIN){
                int clientFd = events[i].data.fd;
                while(true){
                    const int BUFFERSIZE = 1024;
                    char buffer[BUFFERSIZE];
                    

                    ssize_t n = read(clientFd,buffer,BUFFERSIZE);
                    cout<<"total data read : "<<n<<endl;

                    if(n < 0){
                        if(errno == EAGAIN || errno == EWOULDBLOCK) break;
                        perror("read()");
                        epoll_ctl(ePollFd, EPOLL_CTL_DEL, clientFd,NULL);
                        close(clientFd);
                        writeBuffer.erase(clientFd);
                        lastActivityTimeStamp.erase(clientFd);
                        SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                        break;
                    }

                    else if(n == 0){
                        std::cout<<"Client Closed through interrupt "<<clientFd<<std::endl;
                        writeBuffer.erase(clientFd);
                        lastActivityTimeStamp.erase(clientFd);
                        epoll_ctl(ePollFd, EPOLL_CTL_DEL, events[i].data.fd, NULL);
                        close(clientFd);
                        SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                        break;
                    }

                    else{
                        ssize_t written = write(clientFd, buffer, n);
                        lastActivityTimeStamp[clientFd] = time(NULL);
                        printf("written=%zd n=%zd\n", written, n);
                        if((int)written == n){
                            cout<<"Write completed for ClientFd : "<<clientFd<<" Data Size : "<<n<<endl;                     
                        }
                        else if((int)written < 0){
                            if(errno == EAGAIN){
                                ActivateListenForEpollOut(ePollFd, clientFd, writeBuffer, 0, buffer, n);

                            }else{
                                perror("write");
                                writeBuffer.erase(clientFd);
                                lastActivityTimeStamp.erase(clientFd);
                                close(clientFd);
                                SetListening(bListeningActive,ePollFd,listeningSocket,&event);
                            }
                            
                        }
                        else if((int)written < n){
                            ActivateListenForEpollOut(ePollFd, clientFd, writeBuffer, written, buffer, n);
                        }
                        
                        break;
                    }
                }
            }
        
            
        }
        RemoveIdleClients(ePollFd, writeBuffer, lastActivityTimeStamp);
        

    }

    close(listeningSocket);
    close(ePollFd);

    return 0;
}