#include "server.h"
#include "utils.h"  // Include Utils for cryptographic operations
#include <iostream>
#include <grpcpp/grpcpp.h>


Server::Server(const std::string& id)
    : replica_id_(id), current_view_(0), sequence_number_(0), utils_(id), db_(id) {}
  

void Server::reset() {
    // Reset atomic variables
    current_view_.store(0);
    sequence_number_.store(0);
    is_byzantine_.store(false);
    is_inactive_.store(false);

    // Reset maps and sets
    prepare_counts_.clear();
    commit_counts_.clear();
    view_change_counts_.clear();
    aggregated_vc_counts_.clear();
    prepare_signatures_.clear();
    commit_signatures_.clear();
    digests_.clear();
    viewchange_requests_.clear();
    replicas_in_quorom_.clear();
    replicas_in_commit_quorom_.clear();
    waiting_for_prepares_.clear();
    waiting_for_commits_.clear();
    waiting_for_view_change_.clear();
    requests_.clear();
    executed_sequence_numbers_.clear();
    multicasted_aggregated_prepare_.clear();
    multicasted_aggregated_commit_.clear();
    multicasted_aggregated_viewchange_.clear();
    pbft_status_.clear();
    pending_requests_.clear();
    request_times_.clear();

    db_.reset();
}

void Server::ExecuteTransaction(const std::string& sender, const std::string& receiver, int amount, const std::string& transaction_id, int64_t sequence_number) {
    Transaction txn = (transaction_id.empty()) 
                    ? Transaction(sender, receiver, amount) 
                    : Transaction(sender, receiver, amount, transaction_id);
    txn.setCommitTime();
    txn.start_time = request_times_[sequence_number];
    db_.transactionBlocks.push_back(txn);
    if (db_.balances[sender] >= amount) {
      db_.balances[sender] -= amount;
      db_.balances[receiver] += amount;
    }
}

// Handle client request and initiate PrePrepare phase
grpc::Status Server::HandleRequest(const pbft::Request* request, pbft::Reply* reply = nullptr) {
    // Compute digest of the request using Utils
    std::vector<unsigned char> digest = utils_.ComputeDigest(request->client_id() + request->operation() + std::to_string(request->timestamp()));

    int64_t current_sequence = sequence_number_.fetch_add(1);
    // Create PrePrepare message
    pbft::PrePrepareRequest pre_prepare_msg;
    pre_prepare_msg.set_view_number(current_view_.load());
    pre_prepare_msg.set_sequence_number(current_sequence);
    *pre_prepare_msg.mutable_request() = *request;
    pre_prepare_msg.set_digest(digest.data(), digest.size());
    pre_prepare_msg.set_replica_id(replica_id_);
    std::vector<unsigned char> signature = utils_.SignMessage(std::vector<unsigned char>(digest.begin(), digest.end()));
    pre_prepare_msg.set_leader_signature(signature.data(), signature.size());

    // Multicast PrePrepare message to all replicas
    pbft_.SendPrePrepareMessage(pre_prepare_msg);
    prepare_counts_[current_sequence] = 0;

    // Send ack to client if reply object provided
    if (reply) {
        reply->set_client_id(request->client_id());
        reply->set_result("Preprepare Initiated");
        reply->set_timestamp(request->timestamp());
        reply->set_sequence_number(current_sequence);
    }

    return grpc::Status::OK;
}
 
grpc::Status Server::SendRequest(grpc::ServerContext* context, const pbft::Request* request,
                                 pbft::Reply* reply) {
    std::lock_guard<std::mutex> guard(request_mutex_);
    if (request->view_change()) {
        std::cout << "Received View change request from client: " << request->client_id() << std::endl;
        
        // Store the request for retry after view change
        int64_t current_sequence = sequence_number_.load();
        pending_requests_[current_sequence] = *request;
        
        pbft_.InitiateViewChange(current_view_, pbft_status_, digests_);
        
        // Let client know view change is in progress
        reply->set_client_id(request->client_id());
        reply->set_result("View Change Initiated");
        reply->set_timestamp(request->timestamp());
        reply->set_sequence_number(current_sequence);
        
        return grpc::Status::OK;
    }
    std::cout << "Received request from client: " << request->client_id() << std::endl;
    return HandleRequest(request, reply);
}

// Handle PrePrepare message from leader
grpc ::Status Server :: PrePrepare(grpc ::ServerContext *context, const pbft :: PrePrepareRequest *pre_prepare, google ::protobuf ::Empty *empty) {

  std :: cout << "Received Pre-prepare message with sequence number: "
              << pre_prepare->sequence_number() << std ::endl;
  if (is_inactive_)
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Could not Reach Server");
  std::lock_guard<std::mutex> guard(pre_prepare_mutex_);  
  HandlePrePrepare(*pre_prepare);

  return grpc ::Status ::OK;
}

// Helper method to handle PrePrepare phase logic
void Server::HandlePrePrepare(const pbft::PrePrepareRequest &pre_prepare) {
    if (!digests_[pre_prepare.view_number()][pre_prepare.sequence_number()].empty()) {
        std::cout << "Digest for this Sequence number already Exists...\n";
        return;
    }

    std::vector<unsigned char> computed_digest = utils_.ComputeDigest(pre_prepare.request().client_id() + pre_prepare.request().operation() + std::to_string(pre_prepare.request().timestamp()));
    if (computed_digest != std::vector<unsigned char>(pre_prepare.digest().begin(), pre_prepare.digest().end())) {
        std::cerr << "Invalid digest in Pre-prepare message!" << std::endl;
        return;
    }

    // Directly modify the digests and requests without any locks
    digests_[pre_prepare.view_number()][pre_prepare.sequence_number()] = computed_digest;
    requests_[pre_prepare.sequence_number()] = pre_prepare.request().operation();
    
    bool is_valid_signature = utils_.VerifySignature(
        std::vector<unsigned char>(pre_prepare.digest().begin(), pre_prepare.digest().end()),
        std::vector<unsigned char>(pre_prepare.leader_signature().begin(), pre_prepare.leader_signature().end()),
        pre_prepare.replica_id()
    );
  
    if (!is_valid_signature) {
        std::cerr << "Invalid signature in Pre-prepare message!" << std::endl;
        return;
    }
    request_times_[pre_prepare.sequence_number()] = pre_prepare.request().timestamp();
    // Update the pbft status without locks

    pbft_status_[pre_prepare.sequence_number()] = Status::PREPREPARED;
    

    // Prepare message to send back to leader (collector)
    pbft::PrepareRequest prepare_msg;
    prepare_msg.set_view_number(pre_prepare.view_number());
    prepare_msg.set_sequence_number(pre_prepare.sequence_number());
    prepare_msg.set_replica_id(replica_id_);
    prepare_msg.set_digest(pre_prepare.digest());

    // Sign the Prepare message using private key
    std::vector<unsigned char> signature = utils_.SignMessage(computed_digest);
    prepare_msg.set_signature(signature.data(), signature.size());

    // Send Prepare message back to the leader
    auto it = CLIENT_PORT_MAPPINGS.begin();
    std::advance(it, current_view_.load()); 
    if (it != CLIENT_PORT_MAPPINGS.end()) {
        Client client(grpc::CreateChannel("localhost:" + std::to_string(it->second), grpc::InsecureChannelCredentials()));
        client.SendPrepare(prepare_msg);
    }
}

// Handle Prepare message from a replica
grpc ::Status Server :: Prepare(grpc ::ServerContext *context, const pbft :: PrepareRequest *prepare,
                                google ::protobuf ::Empty *empty) {

     
   HandlePrepare(*prepare);

   return grpc ::Status ::OK;
}

// Helper method to handle Prepare phase logic
void Server::HandlePrepare(const pbft::PrepareRequest &prepare) {
    // Check if the digest matches the expected one, without locking
    std::unique_lock<std::mutex> lock(prepare_mutex_);
    if (std::vector<unsigned char>(prepare.digest().begin(), prepare.digest().end()) != digests_[prepare.view_number()][prepare.sequence_number()]) {
        std::cout << "Invalid Digest Received in Prepare" << std::endl;
        return;
    }

    if (!prepare.is_aggregated()) {
        // Increment prepare count without locks
        prepare_counts_[prepare.sequence_number()]++;
        std::cout << "non aggregated prepare from " << prepare.replica_id() << " increased prepare count now it is " << prepare_counts_[prepare.sequence_number()] << std::endl;

        // Store the signature without locks
        prepare_signatures_[prepare.sequence_number()][prepare.replica_id()] = std::vector<unsigned char>(prepare.signature().begin(), prepare.signature().end());

        // Add to quorum without locks
        replicas_in_quorom_[prepare.sequence_number()].push_back(prepare.replica_id());
        std::cout << prepare.replica_id() << " pushed to quorum.\n";

        int prepare_count = prepare_counts_[prepare.sequence_number()];

        bool should_multicast = false;
        if (prepare_count >= threshold_ && !waiting_for_prepares_[prepare.sequence_number()] && !is_byzantine_.load()) {
            waiting_for_prepares_[prepare.sequence_number()] = true;
            should_multicast = true;
        }

        if (should_multicast) {
            lock.unlock();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            lock.lock();

            bool already_multicasted = false;
            if (!multicasted_aggregated_prepare_[prepare.sequence_number()]) {
                multicasted_aggregated_prepare_[prepare.sequence_number()] = true;
                already_multicasted = true;
            }

            if (already_multicasted) {
                std::cout << "prepare threshold reached , initiating prepare Multicast." << std::endl;
                pbft::PrepareRequest aggregated_prepare;
                aggregated_prepare.set_view_number(prepare.view_number());
                aggregated_prepare.set_sequence_number(prepare.sequence_number());
                aggregated_prepare.set_replica_id(replica_id_);
                aggregated_prepare.set_is_aggregated(true);
                aggregated_prepare.set_digest(prepare.digest());

                // Directly access the prepare_signatures_ without locking
                for (const auto& [replica_id, signature] : prepare_signatures_[prepare.sequence_number()]) {
                    pbft::Signature* sig = aggregated_prepare.add_signatures();
                    sig->set_replica_id(replica_id);
                    sig->set_signature(signature.data(), signature.size());
                }

                // Access replicas_in_quorum_ without locking
                std::vector<std::string> replicas_in_quorum = replicas_in_quorom_[prepare.sequence_number()];
                if (std::find(replicas_in_quorum.begin(), replicas_in_quorum.end(), replica_id_) != replicas_in_quorum.end()) {
                  if(!is_byzantine_.load()){
                    pbft_.ProcessAggregatedPrepare(aggregated_prepare, utils_, replica_id_, current_view_, digests_, pbft_status_);
                  }
                    
                }
                pbft_.MulticastAggregatedPrepare(aggregated_prepare, replicas_in_quorum);
            }
        }
    } else {
        // This is an aggregated message, verify the aggregated signatures
        if (!is_byzantine_.load()) {
            pbft_.ProcessAggregatedPrepare(prepare, utils_, replica_id_, current_view_, digests_, pbft_status_);
        }
    }
}
// Handle Commit message from a replica
grpc ::Status Server :: Commit(grpc::ServerContext *context, const pbft::CommitRequest *commit,
                               google::protobuf ::Empty *empty) {
   HandleCommit(*commit);

   return grpc::Status::OK;
}

// Helper method to handle Commit phase logic
void Server::HandleCommit(const pbft::CommitRequest &commit) {
    std::unique_lock<std::mutex> lock(commit_mutex_);
    if (std::vector<unsigned char>(commit.digest().begin(), commit.digest().end()) != digests_[commit.view_number()][commit.sequence_number()]) {
        std::cout << "Invalid Digest Received in Commit" << std::endl;
        return;
    }

    if (!commit.is_aggregated()) {
        commit_counts_[commit.sequence_number()]++;
        std::cout << "non aggregated commit from " << commit.replica_id() << " commit count now it is " << commit_counts_[commit.sequence_number()] << std::endl;

        commit_signatures_[commit.sequence_number()][commit.replica_id()] = std::vector<unsigned char>(commit.signature().begin(), commit.signature().end());
        replicas_in_commit_quorom_[commit.sequence_number()].push_back(commit.replica_id());
        int commit_count = commit_counts_[commit.sequence_number()];
        int prepare_count = prepare_counts_[commit.sequence_number()];

        if (commit_count >= threshold_) {
            bool should_multicast = false;
            if (!waiting_for_commits_[commit.sequence_number()] && !multicasted_aggregated_commit_[commit.sequence_number()]) {
                multicasted_aggregated_commit_[commit.sequence_number()] = true;
                waiting_for_commits_[commit.sequence_number()] = true;
                should_multicast = true;
            }

            if (should_multicast) {
                lock.unlock();
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                lock.lock();
                std::cout << "commit threshold reached, initiating commit Multicast." << std::endl;
                pbft::CommitRequest aggregated_commit;
                aggregated_commit.set_view_number(commit.view_number());
                aggregated_commit.set_sequence_number(commit.sequence_number());
                aggregated_commit.set_replica_id(replica_id_);
                aggregated_commit.set_is_aggregated(true);
                aggregated_commit.set_digest(commit.digest());

                for (const auto& [replica_id, signature] : commit_signatures_[commit.sequence_number()]) {
                    pbft::Signature* sig = aggregated_commit.add_signatures();
                    sig->set_replica_id(replica_id);
                    sig->set_signature(signature.data(), signature.size());
                }

                std::vector<std::string>& commit_quorom = replicas_in_commit_quorom_[commit.sequence_number()];
                if (std::find(commit_quorom.begin(), commit_quorom.end(), replica_id_) != commit_quorom.end()) { // wasnt included in commit quorom as same thread.
                      ProcessAggregatedCommit(aggregated_commit);
                }
                pbft_.MulticastCommit(aggregated_commit, commit_quorom);
            }
        }
    } else {
        ProcessAggregatedCommit(commit);
    }
}

void Server::ProcessAggregatedCommit(const pbft::CommitRequest &commit) {
    std::cout << "Processing aggregated commit from replica " << commit.replica_id() << "\n";

    bool all_signatures_valid = true;
    for (const auto& sig : commit.signatures()) {
        bool is_valid = utils_.VerifySignature(
            std::vector<unsigned char>(commit.digest().begin(), commit.digest().end()),
            std::vector<unsigned char>(sig.signature().begin(), sig.signature().end()),
            sig.replica_id()
        );
        if (!is_valid) {
            all_signatures_valid = false;
            std::cerr << "Invalid signature from replica " << sig.replica_id() << " in aggregated Commit message!\n";
            break;
        }
    }

    if (!all_signatures_valid) {
        std::cerr << "Invalid signature(s) in aggregated Commit message!\n";
        return;
    }
    pbft_status_[commit.sequence_number()] = Status::COMMITED;

    std::string operation = requests_[commit.sequence_number()];
    bool execution_pass = false;
    if (commit.sequence_number() == 0) {
      if (executed_sequence_numbers_.find(commit.sequence_number()) == executed_sequence_numbers_.end())
        execution_pass = true;
    }
    else {
      if (executed_sequence_numbers_.find(commit.sequence_number() - 1) != executed_sequence_numbers_.end())
      {
        if (executed_sequence_numbers_.find(commit.sequence_number()) == executed_sequence_numbers_.end())
          execution_pass = true;
      }

    }
  
    if (execution_pass) {

      ExecuteTransaction(operation.substr(0,1), operation.substr(1,1), std::stoi(operation.substr(2)), "", commit.sequence_number());
      executed_sequence_numbers_.insert(commit.sequence_number());
      pbft_status_[commit.sequence_number()] = Status::EXECUTED;


      pbft::RespondRequest request_response;
      request_response.set_sequence_number(commit.sequence_number());
      request_response.set_view_number(current_view_);
      request_response.set_replica_id(replica_id_);
      request_response.set_response_status("executed");
      pbft_.RespondToClient(request_response);
    }
}

grpc::Status Server::ViewChange(grpc::ServerContext* context, const pbft::ViewchangeRequest* request, google::protobuf::Empty* empty) {
    std::unique_lock<std::mutex> lock(view_change_mutex_);

    if(request->is_new_view()){
        current_view_ = request->new_view();
        std::cout << "new_view message received; updated to " << current_view_ << std::endl;
        // Reset view change related state
        prepare_counts_.clear();     // Will start fresh for new view
        commit_counts_.clear();
        view_change_counts_.clear();
        aggregated_vc_counts_.clear();
        waiting_for_view_change_.clear();
        multicasted_aggregated_viewchange_.clear();
    }

    if (!request->is_aggregated()) {
        // Collect prepared states for the correct view number
        std::cout << "Received View change request from replica " << request->replica_id() << "\n";

        view_change_counts_[current_view_]++;
        
        bool should_cast = false;
        if (view_change_counts_[current_view_] >= threshold_ && !waiting_for_view_change_[current_view_] && !multicasted_aggregated_viewchange_[current_view_]) {
            multicasted_aggregated_viewchange_[current_view_] = true;
            waiting_for_view_change_[current_view_] = true;
            should_cast = true;
        }

        if (should_cast) {
          std::cout << "receveid thresholod view change, waiting for thers\n";
            lock.unlock();
            std::this_thread::sleep_for(std::chrono::milliseconds(300));
            lock.lock();

            int next_view_leader = (current_view_ + 1) % 7;
            pbft_.SendAggregatedViewChange(next_view_leader, viewchange_requests_[current_view_], current_view_);
            waiting_for_view_change_[current_view_] = false;
        }
    }
    else {
        // Handle aggregated view change message (only processed by new leader)
        int new_view = (current_view_ + 1) % CLIENT_PORT_MAPPINGS.size();
        
        if (!is_byzantine_) {
            // Count this aggregated view change using separate counter
            int view_to_change = request->current_view();
            aggregated_vc_counts_[view_to_change]++;
            
            if (aggregated_vc_counts_[view_to_change] >= threshold_ && 
                !waiting_for_view_change_[view_to_change]) {
                
                waiting_for_view_change_[view_to_change] = true;
                std::cout << "receveid aggregated view change, waiting for thers\n";
                
                // Wait for potential additional messages
                lock.unlock();
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                lock.lock();
                
                if (!multicasted_aggregated_viewchange_[view_to_change]) {
                    multicasted_aggregated_viewchange_[view_to_change] = true;
                    
                    // Broadcast new view message
                    pbft_.MulticastNewView(new_view);
                }
            }
        }

    }

    return grpc::Status::OK;
}

grpc::Status Server::PrintStatus(grpc::ServerContext* context, const pbft::StatusRequest* request, pbft::StatusResponse* response ) {
  response->set_pbft_status(STATUS_TO_STRING[pbft_status_[request->sequence_number()]]);
  return grpc::Status::OK;
}

grpc::Status Server::SetByzantine(grpc::ServerContext* context, const google::protobuf::Empty* empty, google::protobuf::Empty* rempty) {
  is_byzantine_ = true;
  return grpc::Status::OK;
}

grpc::Status Server::SetInactive(grpc::ServerContext* context, const google::protobuf::Empty* empty, google::protobuf::Empty* rempty) {

  is_inactive_ = true;
  return grpc::Status::OK;
}

grpc::Status Server::Flush(grpc::ServerContext* context, const google::protobuf::Empty* empty, google::protobuf::Empty* rempty) {
  reset();
  std::cout<< "------------Server Reset -------------\n";
  return grpc::Status::OK;
}

grpc::Status Server::PrintDB(grpc::ServerContext* context, const google::protobuf::Empty* request, pbft::DBResponse* response) {
    int index = 0;
    for (auto& pair : db_.balances) {
        if (index >= 10) break;
        response->GetReflection()->SetInt64(response, response->GetDescriptor()->field(index), pair.second);
        index++;
    }
    return grpc::Status::OK;
}

grpc::Status Server::PrintLog(grpc::ServerContext* context, const google::protobuf::Empty* request, pbft::LogResponse* response) {
    std::stringstream log;
    
    // Iterate through all sequence numbers
    std::set<int> all_sequences;
    for (const auto& pair : pbft_status_) {
        all_sequences.insert(pair.first);
    }
    for (const auto& pair : requests_) {
        all_sequences.insert(pair.first);
    }

    for (int seq : all_sequences) {
        log << "Sequence " << seq << ": ";
        
        // Get status if exists
        if (pbft_status_.find(seq) != pbft_status_.end()) {
            log << STATUS_TO_STRING[pbft_status_[seq]];
        } else {
            log << "NO_STATUS";
        }
        
        log << " || ";
        
        // Get request if exists
        if (requests_.find(seq) != requests_.end()) {
            log << requests_[seq];
        } else {
            log << "NO_REQUEST";
        }
        
        log << "\n";
    }

    response->set_log(log.str());
    return grpc::Status::OK;
}

grpc::Status Server::Latency(grpc::ServerContext* context, const pbft::LatencyRequest* request, pbft::LatencyResponse* response) {
  long long txn_count = 0;
  long long latencySum = 0;

  for(auto& txn : db_.transactionBlocks) {
    auto duration_in_ms = (txn.commit_time.time_since_epoch() / std::chrono::milliseconds(1)) - txn.start_time;
    latencySum += duration_in_ms;
    txn_count++;
  }
  if (txn_count != 0) {
      float avg_latency = static_cast<float>(latencySum) / txn_count;
      std::ostringstream oss;
      oss << std::fixed << std::setprecision(3) << avg_latency; // Set precision to 3
      response->set_latency(oss.str() + " ms.");
  } else {
      response->set_latency("0.000 ms.");
  }
  return grpc::Status::OK;
}

                      
void RunServer(const std::string& server_address, const std::string& replica_id) {
    Server service(replica_id);
    
    grpc::ServerBuilder builder;
    
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    
    builder.RegisterService(&service);
    
    auto server = builder.BuildAndStart();
    
    std::cout << "Server listening on " << server_address << std::endl;

    server->Wait();
}

int main(int argc, char** argv) {
    if (argc != 3) {
        std::cerr << "Usage: " << argv[0] << " <replica_id> <port>" << std::endl;
        return 1;
    }

    // Get replica ID and port from command line arguments
    REPLICA_ID = argv[1];
    
    std::string port = argv[2];

    std::string server_address = "0.0.0.0:" + port;

    signal(SIGINT, signalHandler);
    RunServer(server_address, REPLICA_ID);

    return 0;
}