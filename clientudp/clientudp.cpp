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

struct IncomingPacket;

struct player {
	uint8_t playerId;
	uint8_t hp;
	float positionX;
	float positionY;
	float angleOfView;
};
// first layer Domain Object — Message
struct message {
	std::vector<uint8_t> payload;
	sockaddr_in targetSockaddr_;
	message(std::vector<uint8_t> vec, sockaddr_in targetSockaddr) : payload(std::move(vec)), targetSockaddr_(targetSockaddr) {};
};

// second layer Transport Layer
class ITransport {
public:
	virtual ~ITransport() = default;

	using DataCallback = std::function<void(std::span<const uint8_t> data, sockaddr_in targetSockaddr, std::function<void(IncomingPacket packet)> queuePush)>;
	using QueuePush = std::function<void(IncomingPacket packet)>;
	virtual void startReceive(DataCallback cb, QueuePush qp) = 0;

	virtual void send(message msg) = 0;

	virtual void stopReceive() = 0;
};

class UDPTransport : public ITransport {
private:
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
		currentSockaddr_.sin_addr.S_un.S_addr = htonl(INADDR_ANY);
		currentSockaddr_.sin_port = htons(port);
		createAndBindSock();
	};
	UDPTransport() {
		if (WSAStartup(MAKEWORD(2, 2), &data) != 0)
			throw std::runtime_error("WSAStartup failed");
		currentSockaddr_.sin_family = AF_INET;
		currentSockaddr_.sin_addr.S_un.S_addr = ADDR_ANY;
		createAndBindSock();
	};

	~UDPTransport() {
		stopReceive();
		WSACleanup();
	};

	void startReceive(DataCallback cb, QueuePush qp) override {
		createAndBindSock();

		readerThread = std::thread([this, cb = std::move(cb), qp = std::move(qp)]() {

			sockaddr_in targetSockaddr;
			targetSockaddr.sin_family = AF_INET;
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
				if (cb) {
					cb(std::span<const uint8_t>(buffer, len), targetSockaddr, qp);
				}
			}
			});
	};

	void send(message msg) override {
		createAndBindSock();
		sendto(currentSocket_, reinterpret_cast<const char*>(msg.payload.data()), static_cast<int>(msg.payload.size()), 0, (sockaddr*)&msg.targetSockaddr_, sizeof(msg.targetSockaddr_));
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

using ParsedData = std::variant<player>;

struct IncomingPacket {
	ParsedData structure_;
	sockaddr_in sender_;
};

void feedData(std::span<const uint8_t> data, sockaddr_in targetSockaddr, std::function<void(IncomingPacket packet)> queuePush) {
	if (data.size() < sizeof(MsgId)) return;

	MsgId id;
	memcpy(&id, data.data(), sizeof(MsgId));
	std::span<const uint8_t> payload = data.subspan(sizeof(MsgId));

	switch (id) {
	case(1): {
		player player1;
		memcpy(&player1, payload.data(), sizeof(player));
		queuePush(IncomingPacket{ player1, targetSockaddr });
		break;
	}
	default: {
		break;
	}
	}
}

// third layer Parser&Serialize Layer — Correspondence map

template<typename T>
struct CorMap;

template<> struct CorMap<player> { static constexpr MsgId id = 1; };

// third layer Parser&Serialize Layer — MessageSerializer
template<typename T>
message serializeData(T structure, sockaddr_in targetSockaddr) {
	std::vector<uint8_t> buffer(sizeof(structure) + sizeof(MsgId));
	MsgId id = CorMap<T>::id;
	switch (id) {
	case(1): {
		memcpy(buffer.data(), &id, sizeof(MsgId));
		memcpy(buffer.data() + sizeof(MsgId), &structure, sizeof(structure));
		return message(buffer, targetSockaddr);
	}
	default: {
		throw std::invalid_argument("Invalid structure");
	}
	}
}

//fourth layer queue

class queueOfMesseges {
	std::queue<IncomingPacket> queue_;
	std::mutex mutex_;
public:
	void push(IncomingPacket packet) {
		std::lock_guard<std::mutex> lock(mutex_);
		queue_.push(packet);
	}

	bool pop(IncomingPacket& packet) {
		std::lock_guard<std::mutex> lock(mutex_);
		if (queue_.empty()) {
			return false;
		}
		packet = std::move(queue_.front());
		queue_.pop();
		return true;
	}
};

int main() {
	player player1{1, 400, 0, 5.213213, 0};
	int port;
	std::cin >> port;
	sockaddr_in targetSockaddr;
	targetSockaddr.sin_family = AF_INET;
	inet_pton(AF_INET, "127.0.0.1", &targetSockaddr.sin_addr);
	targetSockaddr.sin_port = htons(port);
	try {
		message msg = serializeData(player1, targetSockaddr);
		UDPTransport udptrans(8000);

		queueOfMesseges queue;
		udptrans.send(msg);
	}
	catch (std::exception& e)
	{
		std::cerr << "Erorr: " << e.what() << "\n";
	}
	

}
