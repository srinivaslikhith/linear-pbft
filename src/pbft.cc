#include <grpcpp/grpcpp.h>
#include "pbft.grpc.pb.h"
#include "server.h"
#include "pbft.h"

// client implementation 
Client::Client(std::shared_ptr<grpc::Channel> channel)
    : stub_(pbft::PBFTService::NewStub(channel)) {}

void Client::SendPrePrepare(const pbft::PrePrepareRequest& msg) {
    google::protobuf::Empty empty;
    grpc::ClientContext context;

    grpc::Status status = stub_->PrePrepare(&context, msg, &empty);
    
    if (!status.ok()) {
        std::cerr << "Failed to send PrePrepare to replica " << msg.replica_id() << ": " << status.error_message() << std::endl;
    } else {
        std::cout << " Sent PrePrepare " << std::endl;
    }
}

void Client::SendPrepare(const pbft::PrepareRequest& prepare) {
    google::protobuf::Empty empty;
    grpc::ClientContext context;
    grpc::Status status = stub_->Prepare(&context, prepare, &empty);

    if (!status.ok()) {
        std::cerr << "Failed to send Prepare to replica " << ": " << status.error_message() << std::endl;
    } else {
        std::cout << "Sent Prepare " << std::endl;
    }

}

void Client::SendCommit(const pbft::CommitRequest& commit) {
    google::protobuf::Empty empty;
    grpc::ClientContext context;
    grpc::Status status = stub_->Commit(&context, commit, &empty);

    if (!status.ok()) {
        std::cerr << "Failed to send commit to replica " << ": " << status.error_message() << std::endl;
    } else {
        std::cout << "sent commit" << std::endl;
    }

}

void Client::SendViewChange(const pbft::ViewchangeRequest& request) {
    google::protobuf::Empty empty;
    grpc::ClientContext context;
    grpc::Status status = stub_->ViewChange(&context, request, &empty);

    if (!status.ok()) {
        std::cerr << "Failed to View Change replica " << ": " << status.error_message() << std::endl;
    } else {
        std::cout << "sent view change" << std::endl;
    }
}

void PBFTH::SendPrePrepareMessage(const pbft::PrePrepareRequest& msg) {
    std::cout << "Sending Pre-prepare with sequence number: " << msg.sequence_number() << std::endl;
    std::vector<std::future<void>> futures;

    for (const auto& pair : CLIENT_PORT_MAPPINGS) {
        futures.push_back(std::async(std::launch::async, [pair, msg]() {
            Client client(grpc::CreateChannel("localhost:" + std::to_string(pair.second), grpc::InsecureChannelCredentials()));
            client.SendPrePrepare(msg);
        }));
    }
    for (auto& future : futures) {
        future.get();
    }
}

void PBFTH::MulticastAggregatedPrepare(const pbft::PrepareRequest& prepare, std::vector<std::string>& quorom) {
    std::cout << "Multicasting aggregated prepare of sequence number " << prepare.sequence_number() << std::endl;
    std::vector<std::future<void>> futures;

    for (std::string replica : quorom) {


        if (replica != prepare.replica_id()) {
            futures.push_back(std::async(std::launch::async, [this, replica, prepare]() {
                Client client(grpc::CreateChannel("localhost:" + std::to_string(CLIENT_PORT_MAPPINGS[replica]), grpc::InsecureChannelCredentials()));
                client.SendPrepare(prepare);
                std::cout << "Multicasted aggregated prepare of sequnce number" << prepare.sequence_number() << "to " << replica << std::endl;
            }));
        }
        
        
    }
    for (auto& future : futures) {
        future.get();
    }

}

void PBFTH::MulticastCommit(const pbft::CommitRequest& commit, std::vector<std::string>& quorom) {
    std::cout << "Multicasting aggregated commit of sequence number " << commit.sequence_number() << std::endl;
    std::vector<std::future<void>> futures;

    for (std::string replica : quorom) {


        if (replica != commit.replica_id()) {
            futures.push_back(std::async(std::launch::async, [this, replica, commit]() {
                Client client(grpc::CreateChannel("localhost:" + std::to_string(CLIENT_PORT_MAPPINGS[replica]), grpc::InsecureChannelCredentials()));
                client.SendCommit(commit);
            }));
        }
        
        
    }
    for (auto& future : futures) {
        future.get();
    }

}

void Client::RespondToClient(const pbft::RespondRequest& request_response) {
    google::protobuf::Empty empty;
    grpc::ClientContext context;
    grpc::Status status = stub_->Respond(&context, request_response, &empty);
    if (!status.ok()) {
        std::cerr << "Failed to respond to Client " << ": " << status.error_message() << std::endl;
    } else {
        std::cout << "Successfully responded to Client : Sequnce number is " << request_response.sequence_number() << std::endl;
    }
}

void PBFTH::RespondToClient(const pbft::RespondRequest& request_response) {
    Client client(grpc::CreateChannel("localhost:5050", grpc::InsecureChannelCredentials()));
    client.RespondToClient(request_response);
}

void PBFTH::ProcessAggregatedPrepare(
    const pbft::PrepareRequest& prepare,
    Utils& utils_,
    std::string& replica_id_,
    std::atomic<int>& current_view_,
    std::map<int, std::map<int, std::vector<unsigned char>>>& digests_,
    std::map<int, Status>& pbft_status_
) {
    bool all_signatures_valid = true;
    for (const auto& sig : prepare.signatures()) {
        bool is_valid = utils_.VerifySignature(
            digests_[prepare.view_number()][prepare.sequence_number()],
            std::vector<unsigned char>(sig.signature().begin(), sig.signature().end()),
            sig.replica_id()
        );
        if (!is_valid) {
            all_signatures_valid = false;
            break;
        }
    }

    if (!all_signatures_valid) {
        std::cerr << "Invalid signature(s) in aggregated Prepare message!" << std::endl;
        return;
    }

    if (pbft_status_[prepare.sequence_number()] == Status::PREPREPARED) {
        pbft_status_[prepare.sequence_number()] = Status::PREPARED;
    }

    // If valid, send commit request to leader
    pbft::CommitRequest commit_msg;
    commit_msg.set_view_number(prepare.view_number());
    commit_msg.set_sequence_number(prepare.sequence_number());
    commit_msg.set_replica_id(replica_id_);
    commit_msg.set_digest(prepare.digest());
    
    // Sign the commit message
    std::vector<unsigned char> commit_signature = utils_.SignMessage(
        std::vector<unsigned char>(prepare.digest().begin(), prepare.digest().end())
    );
    commit_msg.set_signature(commit_signature.data(), commit_signature.size());

    // send commit to the leader.
    auto it = CLIENT_PORT_MAPPINGS.begin();
    std::advance(it, current_view_.load()); 
    if (it != CLIENT_PORT_MAPPINGS.end()) {
        Client client(grpc::CreateChannel("localhost:" + std::to_string(it->second), grpc::InsecureChannelCredentials()));
        client.SendCommit(commit_msg);
    }
}

void PBFTH::InitiateViewChange(std::atomic<int>& current_view_, std::map<int, Status>& pbft_status_, std::map<int, std::map<int, std::vector<unsigned char>>>& digests_){
    std::vector<std::future<void>> futures;
    pbft::ViewchangeRequest request;
    request.set_current_view(current_view_);
    request.set_replica_id(REPLICA_ID);
    for (const auto& status_pair : pbft_status_) {
        const int sequence_number = status_pair.first;
        const Status status = status_pair.second;

        if (status == Status::PREPARED || status == Status::EXECUTED || status == Status::COMMITED) {
            auto digests_iter = digests_.find(current_view_);
            if (digests_iter != digests_.end()) {
                auto digest_iter = digests_iter->second.find(sequence_number);
                if (digest_iter != digests_iter->second.end()) {
                    const auto& digest = digest_iter->second;

                    pbft::PreparedState* prepared_state = request.add_prepared();
                    prepared_state->set_sequence_number(sequence_number);
                    prepared_state->set_digest(digest.data(), digest.size());
                }
            }
        }
    }


    for (const auto& pair : CLIENT_PORT_MAPPINGS) {
        futures.push_back(std::async(std::launch::async, [pair, &request]() {
            Client client(grpc::CreateChannel("localhost:" + std::to_string(pair.second), grpc::InsecureChannelCredentials()));
            client.SendViewChange(request);
        }));
    }
    for (auto& future : futures) {
        future.get();
    }

}

void PBFTH::SendAggregatedViewChange(int& next_view, std::map<int, std::string>& prepares, std::atomic<int>& current_view_) {
    pbft::ViewchangeRequest aggregated_vc;
    aggregated_vc.set_current_view(current_view_);
    aggregated_vc.set_new_view(next_view);
    aggregated_vc.set_replica_id(REPLICA_ID);
    aggregated_vc.set_is_aggregated(true);
    
    // Add prepared states if needed
    for (const auto& [seq_num, digest] : prepares) {
        auto* prepared_state = aggregated_vc.add_prepared();
        prepared_state->set_sequence_number(seq_num);
        prepared_state->set_digest(digest.data(), digest.size());
    }
    
    // Send to next leader
    std::string next_leader_id = "S" + std::to_string(next_view + 1);
    Client client(grpc::CreateChannel(
        "localhost:" + std::to_string(CLIENT_PORT_MAPPINGS[next_leader_id]),
        grpc::InsecureChannelCredentials()));
    client.SendViewChange(aggregated_vc);
}

void PBFTH::MulticastNewView(int& new_view) {
    std::cout << "Start new view multicast" << std::endl;
    std::vector<std::future<void>> futures;
    pbft::ViewchangeRequest request;
    request.set_new_view(new_view);
    request.set_is_new_view(true);
    for (const auto& pair : CLIENT_PORT_MAPPINGS) {
        futures.push_back(std::async(std::launch::async, [pair, &request]() {
            Client client(grpc::CreateChannel("localhost:" + std::to_string(pair.second), grpc::InsecureChannelCredentials()));
            client.SendViewChange(request);
        }));
    }
    for (auto& future : futures) {
        future.get();
    }
}