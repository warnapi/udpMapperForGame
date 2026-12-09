#include <stdio.h>
#include <iostream>
#include <winsock2.h>
#include <WS2tcpip.h>
#include <thread>
#include <vector>
#include <functional>
#include <span>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <map>
#include <typeindex>
#include <queue>
#include <variant>
#include <mutex>

using MsgId = uint8_t;

#pragma comment(lib, "ws2_32.lib")


struct player {
	uint16_t playerId;
	uint16_t hp;
	float positionX;
	float positionY;
	float angleOfView;
};
// first layer Domain Object — Message
struct Message {
	std::vector<uint8_t> payload;
	Message(std::vector<uint8_t> vec) : payload(std::move(vec)) {};
};

// second layer Transport Layer
class ITransport {
public:
	virtual ~ITransport() = default;

	using DataCallback = std::function<void(std::span<const uint8_t>, sockaddr_in targetSockaddr)>;
	virtual void startReceive(DataCallback cb) = 0;

	virtual void send(std::span<const uint8_t> data, const sockaddr_in& targetSockaddr) = 0;

	virtual void stopReceive() = 0;
};

class UDPTransport : public ITransport {
private:
	DataCallback dataCallBack;
	WSADATA data{};
	sockaddr_in currentSockaddr_{};
	SOCKET currentSocket_ = INVALID_SOCKET;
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
		stopReceive();
		WSACleanup();
	};

	void startReceive(DataCallback cb) override {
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
	
	void stopReceive() override {
		running = false;
		if (currentSocket_ != INVALID_SOCKET) {
			closesocket(currentSocket_);
			currentSocket_ = INVALID_SOCKET;
		}
		if (readerThread.joinable()) {
			readerThread.join();
		}
	}
};

// third layer Parser&Serialize Layer — MessageParser
template<typename T>
void feedData(std::span<const uint8_t> data, sockaddr_in targetSockaddr, std::function<void(T structure, sockaddr_in targetSockaddr)> queuePush) {
	if (data.size() < sizeof(MsgId)) return;

	MsgId id;
	memcpy(&id, data.data(), sizeof(MsgId));
	std::span<const uint8_t> payload = data.subspan(sizeof(MsgId));
	
	switch (id) {
		case(1):
			player player1;
			memcpy(&player1, payload.data(), sizeof(player));
			queuePush(player1, targetSockaddr);
			break;
		default:
			break;
	}
}

// third layer Parser&Serialize Layer — Correspondence map

template<typename T>
struct CorMap;

template<> struct CorMap<player> { static constexpr MsgId value = 1; };

// third layer Parser&Serialize Layer — MessageSerializer
template<typename T>
Message serializeData(T structure)  {
	std::vector<uint8_t> buffer(sizeof(structure) + sizeof(MsgId));
	MsgId id = CorMap<T>::id;
	memcpy(buffer.data(), id&, sizeof(MsgId));
	memcpy(buffer.data()+sizeof(MsgId), structure&, sizeof(structure));
	return Message(buffer);
}

//fourth layer queue

using ParsedData = std::variant<player>;


struct IncomingPacket {
	ParsedData structure;
	sockaddr_in sender;
};

class queueOfMesseges {
	std::queue<IncomingPacket> queue_;
public:

};

void main() {

}
