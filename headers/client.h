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
#include <regex>
#include <fstream>
#include <sstream>
#include <algorithm>
#include <string>
#include <iostream>
#include <shared_mutex>
#include <mutex>
#include <condition_variable>

class Client : public pbft::PBFTService::Service {
public:
    Client(std::shared_ptr<grpc::Channel> channel);

    int64_t SendRequest(const std::string& client_id, const std::string& operation, const int64_t& timestamp, const std::string& signature, bool view_change = false);
    std::string PrintStatus(int& seqNum);
    std::string PrintDB();
    std::string PrintLog();
    grpc::Status Respond(grpc::ServerContext* context, const pbft::RespondRequest* request, google::protobuf::Empty* empty) override;
    void StartServer(const std::string& address);
    bool RepliesReceived(int64_t& sequenceNum);
    void setInactive(const std::string& server);
    void setByzantine(const std::string& server);
    void Latency();
    void Flush();

private:
    std::unique_ptr<pbft::PBFTService::Stub> stub_;
};

void MulticastRequest(std::string& client_id, std::string& operation, int64_t& timestamp, std::string& signature);


class CSV {
public:
    void ProcessCSV();
    bool InteractiveMenu();
    void CsvSetInactive(std::string& servers, std::vector<std::string>* activeServers);
    void CsvSetByzantine(std::string& servers, std::vector<std::string>* byzantineServers);
    void CsvTxn(std::string& txn);
    void ProcessBatchTransactions(std::unordered_map<std::string, std::vector<std::string>>& client_transactions);
    std::string filename = "files/transactions.csv";
    std::atomic<int> current_view{0}; 
};

#endif  // CLIENT_H