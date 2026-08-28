#include <stdio.h>
#include <iostream>
#include <winsock2.h>
#include <WS2tcpip.h>
#include <thread>
#include <vector>
#include <functional>
#include <span>

using MsgId = uint32_t;

#pragma comment(lib, "ws2_32.lib")


struct player {
	int hp;
	char* name;
	double positionX;
	double positionY;
	double angleOfView;
};

struct Message {
	MsgId id;
	std::vector<uint8_t> payload;
	Message(MsgId id, std::vector<uint8_t> vec) : id(id), payload(std::move(vec)) {};
};

class ITransport {
public:
	virtual ~ITransport() = default;

	using DataCallback = std::function<void(std::span<const uint8_t>, sockaddr_in targetSockaddr)>;
	virtual void start_receive(DataCallback cb) = 0;

	virtual void send(std::span<const uint8_t> data, const sockaddr_in& targetSockaddr) = 0;

	virtual void stop_receive() = 0;
};

class UDPTransport : public ITransport {
private:
	DataCallback dataCallBack;
	WSADATA data;
	sockaddr_in currentSockaddr_;
	SOCKET currentSocket_;
	std::thread readerThread;
	std::atomic<bool> running = true;

	void createAndBindSock() {
		if (currentSocket_ == INVALID_SOCKET) {
			currentSocket_ = socket(AF_INET, SOCK_DGRAM, 0);
			if (currentSocket_ == INVALID_SOCKET) {
				WSACleanup();
				throw std::runtime_error("socket creation failed");
			}
			if (bind(currentSocket_, (sockaddr*)&currentSockaddr_, sizeof(currentSockaddr_)) == SOCKET_ERROR)
			{
				closesocket(currentSocket_);
				WSACleanup();
				throw std::runtime_error("bind failed");
			}
		}
	};

public:
	UDPTransport(int port) {
		if (WSAStartup(MAKEWORD(2, 2), &data) != 0)
			throw std::runtime_error("WSAStartup failed");
		currentSockaddr_.sin_family = AF_INET;
		currentSockaddr_.sin_addr.S_un.S_addr = ADDR_ANY;
		currentSockaddr_.sin_port = htons(port);

		createAndBindSock();
	};

	~UDPTransport() {
		stop_receive();
		WSACleanup();
	};

	void start_receive(DataCallback cb) override {
		createAndBindSock();
		sockaddr_in targetSockaddr;
		targetSockaddr.sin_family = AF_INET;
		dataCallBack = cb;
		readerThread = std::thread([this, targetSockaddr]() {
			const int sizeOfBuffer = 4096;
			uint8_t buffer[sizeOfBuffer];
			while (running) {
				int TargetSockaddrLen = sizeof(targetSockaddr);
				int len = recvfrom(currentSocket_, (char*)buffer, sizeOfBuffer, 0, (sockaddr*)&targetSockaddr, &TargetSockaddrLen);
				if (len == SOCKET_ERROR) {
					if (WSAGetLastError() == WSAENOTSOCK || !running) {
						break;
					}
					continue;
				}
				if (dataCallBack) {
					dataCallBack(std::span<const uint8_t>(buffer, len), targetSockaddr);
				}
			}
		});
	};

	void send(std::span<const uint8_t> data, const sockaddr_in& targetSockaddr) override {
		createAndBindSock();
		sendto(currentSocket_, reinterpret_cast<const char*>(data.data()), data.size_bytes(), 0, (sockaddr*)&targetSockaddr, sizeof(targetSockaddr));
	};
	
	void stop_receive() override {
		running = false;
		if (currentSocket_ != INVALID_SOCKET) {
			closesocket(currentSocket_);
			currentSocket_ = INVALID_SOCKET;
		}
		if (readerThread.joinable()) {
			readerThread.join();
		}
	}

	sockaddr_in getTargetSockaddr() {
		return this->targetSockaddr_;
	}
};

void main() {

}
