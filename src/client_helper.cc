#include "client.h"

void MulticastRequest(std::string& client_id, std::string& operation, int64_t& timestamp, std::string& signature) {
    std::vector<std::future<void>> futures;

    for (const auto& pair : CLIENT_PORT_MAPPINGS) {
        futures.push_back(std::async(std::launch::async, [pair, client_id, operation, timestamp, signature]() {
            Client client(grpc::CreateChannel("localhost:" + std::to_string(pair.second), grpc::InsecureChannelCredentials()));
            client.SendRequest(client_id, operation, timestamp, signature);
        }));
    }
    for (auto& future : futures) {
        future.get();
    }

}