#ifndef PBFT_H
#define PBFT_H

#include <grpcpp/grpcpp.h>
#include <map>
#include <thread>
#include "pbft.grpc.pb.h"
#include "config.h"
#include "utils.h"
#include <future>
#include <chrono>
#include <shared_mutex>

class PBFTH {
public:
    void SendPrePrepareMessage(const pbft::PrePrepareRequest& msg);
    void MulticastAggregatedPrepare(const pbft::PrepareRequest& prepare, std::vector<std::string>& quorom);
    void MulticastCommit(const pbft::CommitRequest& commit, std::vector<std::string>& quorom);
    void RespondToClient(const pbft::RespondRequest& response_request);
    void ProcessAggregatedPrepare(
        const pbft::PrepareRequest& prepare,
        Utils& utils_,
        std::string& replica_id_,
        std::atomic<int>& current_view_,
        std::map<int, std::map<int, std::vector<unsigned char>>>& digests_,
        std::map<int, Status>& pbft_status_
    );
    void MulticastNewView(int& new_view);
    void SendAggregatedViewChange(int& next_view, std::map<int, std::string>& prepares, std::atomic<int>& current_view_);
    void InitiateViewChange(std::atomic<int>& current_view_, std::map<int, Status>& pbft_status_, std::map<int, std::map<int, std::vector<unsigned char>>>& digests_);


};


#endif // PBFT_H