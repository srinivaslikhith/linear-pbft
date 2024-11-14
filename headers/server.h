#ifndef SERVER_H
#define SERVER_H

#include <set>
#include <grpcpp/grpcpp.h>
#include "pbft.grpc.pb.h"
#include "utils.h"
#include "database.h"
#include "pbft.h"
#include <mutex>
#include <atomic>
#include <algorithm>
#include <csignal>
#include <cstdio>
#include <shared_mutex>
#include <iostream>
#include <iomanip>
#include <sstream>

class Client {
public:
    Client(std::shared_ptr<grpc::Channel> channel);
    void SendPrePrepare(const pbft::PrePrepareRequest& msg);
    void SendPrepare(const pbft::PrepareRequest& prepare);
    void SendCommit(const pbft::CommitRequest& commit);
    void RespondToClient(const pbft::RespondRequest& request_response);
    void SendViewChange(const pbft::ViewchangeRequest& request);

private:
    std::unique_ptr<pbft::PBFTService::Stub> stub_;
};

class Server : public pbft::PBFTService::Service {
public:
    Server(const std::string& id);

    // gRPC service methods
    grpc::Status SendRequest(grpc::ServerContext* context, const pbft::Request* request,
                             pbft::Reply* reply) override;
    grpc::Status PrePrepare(grpc::ServerContext* context, const pbft::PrePrepareRequest* pre_prepare,
                            google::protobuf::Empty* empty) override;
    grpc::Status Prepare(grpc::ServerContext* context, const pbft::PrepareRequest* prepare,
                         google::protobuf::Empty* empty) override;
    grpc::Status Commit(grpc::ServerContext* context, const pbft::CommitRequest* commit,
                        google::protobuf::Empty* empty) override;
    grpc::Status ViewChange(grpc::ServerContext* context, const pbft::ViewchangeRequest* request,
                        google::protobuf::Empty* empty) override;
    grpc::Status PrintStatus(grpc::ServerContext* context, const pbft::StatusRequest* request,
                        pbft::StatusResponse* response) override;
    grpc::Status SetByzantine(grpc::ServerContext* context, const google::protobuf::Empty* request,
                        google::protobuf::Empty* response) override;
    grpc::Status SetInactive(grpc::ServerContext* context, const google::protobuf::Empty* request,
                        google::protobuf::Empty* response) override;
    grpc::Status PrintDB(grpc::ServerContext* context, const google::protobuf::Empty* request,
                        pbft::DBResponse* response) override;
    grpc::Status Flush(grpc::ServerContext* context, const google::protobuf::Empty* request,
                        google::protobuf::Empty* response) override;
    grpc::Status PrintLog(grpc::ServerContext* context, const google::protobuf::Empty* request,
                        pbft::LogResponse* response) override;
    grpc::Status Latency(grpc::ServerContext* context, const pbft::LatencyRequest* request,
                         pbft::LatencyResponse* response) override;
    
    void reset();

private:
    void HandlePrePrepare(const pbft::PrePrepareRequest& pre_prepare);
    void HandlePrepare(const pbft::PrepareRequest& prepare);
    void HandleCommit(const pbft::CommitRequest& commit);
    void ExecuteTransaction(const std::string& sender, const std::string& receiver, int amount, const std::string& transaction_id = "", int64_t sequence_number=0);
    void ProcessAggregatedCommit(const pbft::CommitRequest &commit);
    grpc::Status HandleRequest(const pbft::Request* request, pbft::Reply* reply);

    std::string replica_id_;
    PBFTH pbft_;
    int threshold_ = 5;
    std::atomic<int> current_view_{0};
    std::atomic<int> sequence_number_{0};
    Database db_;
    Utils utils_;

    std::mutex prepare_mutex_, commit_mutex_, pre_prepare_mutex_, request_mutex_, view_change_mutex_;

    std::map<int, int> prepare_counts_;
    std::map<int, int> commit_counts_;
    std::map<int, int> view_change_counts_;
    std::map<int, int> aggregated_vc_counts_;
    std::map<int64_t, std::map<std::string, std::vector<unsigned char>>> prepare_signatures_;
    std::map<int64_t, std::map<std::string, std::vector<unsigned char>>> commit_signatures_;
    std::map<int, std::map<int, std::vector<unsigned char>>> digests_;
    std::map<int, std::map<int, std::string>> viewchange_requests_;
    std::unordered_map<int64_t, std::vector<std::string>> replicas_in_quorom_;
    std::unordered_map<int64_t, std::vector<std::string>> replicas_in_commit_quorom_;
    std::map<int, bool> waiting_for_prepares_;
    std::map<int, bool> waiting_for_commits_;
    std::map<int, bool> waiting_for_view_change_;
    std::map<int, std::string> requests_;
    std::set<int> executed_sequence_numbers_;
    std::map<int, bool> multicasted_aggregated_prepare_;
    std::map<int, bool> multicasted_aggregated_commit_;
    std::map<int, bool> multicasted_aggregated_viewchange_;
    std::map<int, Status> pbft_status_;
    std::map<int64_t, pbft::Request> pending_requests_;
    std::map<int64_t, int64_t> request_times_;

    std::atomic<bool> is_byzantine_{false};
    std::atomic<bool> is_inactive_{false};
};

static void signalHandler(int signum) {
    std::cout << "Interrupt signal (" << signum << ") received.\n";

    // Delete the public key file
    std::string filename = "public_key_" + REPLICA_ID + ".pem";
    if (std::remove(filename.c_str()) != 0) {
        std::cerr << "Error deleting file: " << filename << std::endl;
    } else {
        std::cout << "File deleted successfully: " << filename << std::endl;
    }

    // Terminate program
    exit(signum);
}

#endif // SERVER_H