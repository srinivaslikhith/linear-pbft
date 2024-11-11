#ifndef CLIENT_H
#define CLIENT_H

#include <grpcpp/grpcpp.h>
#include "pbft.grpc.pb.h"
#include "config.h"
#include <string>
#include <thread>
#include <chrono>
#include <set>
#include <map>
#include <future>
class Client : public pbft::PBFTService::Service {
public:
    Client(std::shared_ptr<grpc::Channel> channel);

    int64_t SendRequest(const std::string& client_id, const std::string& operation, const int64_t& timestamp, const std::string& signature);
    grpc::Status Respond(grpc::ServerContext* context, const pbft::RespondRequest* request, google::protobuf::Empty* empty) override;
    void StartServer(const std::string& address);
    bool RepliesReceived(int64_t& sequenceNum);

private:
    std::unique_ptr<pbft::PBFTService::Stub> stub_;
    std::set<int> received_replies_;
    std::map<int, int> replies_count_;
};

void MulticastRequest(std::string& client_id, std::string& operation, int64_t& timestamp, std::string& signature);

#endif  // CLIENT_H