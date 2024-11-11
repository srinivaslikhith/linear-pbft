#include "server.h"
#include "utils.h"  // Include Utils for cryptographic operations
#include <iostream>
#include <grpcpp/grpcpp.h>


Server::Server(const std::string& id)
    : replica_id_(id), current_view_(0), sequence_number_(0), utils_(id), db_(id) {}

void Server::ExecuteTransaction(const std::string& sender, const std::string& receiver, int amount, const std::string& transaction_id) {
    Transaction txn = (transaction_id.empty()) 
                    ? Transaction(sender, receiver, amount) 
                    : Transaction(sender, receiver, amount, transaction_id);
    db_.transactionBlocks.push_back(txn);
    db_.balances[sender] -= amount;
    db_.balances[receiver] += amount;
}

// Handle client request and initiate PrePrepare phase
grpc::Status Server::SendRequest(grpc::ServerContext* context, const pbft::Request* request,
                                 pbft::Reply* reply) {
    std::cout << "Received request from client: " << request->client_id() << std::endl;

    // Compute digest of the request using Utils
    std::vector<unsigned char> digest = utils_.ComputeDigest(request->client_id() + request->operation() + std::to_string(request->timestamp()));

    digests_[sequence_number_] = digest;
    // Create PrePrepare message
    pbft::PrePrepareRequest pre_prepare_msg;
    pre_prepare_msg.set_view_number(current_view_);
    pre_prepare_msg.set_sequence_number(sequence_number_++);
    *pre_prepare_msg.mutable_request() = *request;
    pre_prepare_msg.set_digest(digest.data(), digest.size());
    pre_prepare_msg.set_replica_id(replica_id_);
    std::vector<unsigned char> signature = utils_.SignMessage(std::vector<unsigned char>(digest.begin(), digest.end()));
    pre_prepare_msg.set_leader_signature(signature.data(), signature.size());

    // Multicast PrePrepare message to all replicas
    pbft_.SendPrePrepareMessage(pre_prepare_msg);

    prepare_counts_[pre_prepare_msg.sequence_number()] = 0;

    // Send ack to client.
    reply->set_client_id(request->client_id());
    reply->set_result("Preprepare Initiated");
    reply->set_timestamp(request->timestamp());
    reply->set_sequence_number(pre_prepare_msg.sequence_number());

    return grpc::Status::OK;
}

// Handle PrePrepare message from leader
grpc ::Status Server :: PrePrepare(grpc ::ServerContext *context, const pbft :: PrePrepareRequest *pre_prepare,
                                google ::protobuf ::Empty *empty) {
   std :: cout << "Received Pre-prepare message with sequence number: "
               << pre_prepare->sequence_number() << std ::endl;

   HandlePrePrepare(*pre_prepare);

   return grpc ::Status ::OK;
}

// Helper method to handle PrePrepare phase logic
void Server ::HandlePrePrepare(const pbft :: PrePrepareRequest &pre_prepare){
   std::vector<unsigned char> computed_digest = utils_.ComputeDigest(pre_prepare.request().client_id() + pre_prepare.request().operation() + std::to_string(pre_prepare.request().timestamp()));
   
   if (computed_digest != std::vector<unsigned char>(pre_prepare.digest().begin(), pre_prepare.digest().end())) {
       std :: cerr << "Invalid digest in Pre-prepare message!" << std ::endl;
       return;
   }

  digests_[pre_prepare.sequence_number()] = computed_digest;
  requests_[pre_prepare.sequence_number()] = pre_prepare.request().operation();
   
  bool is_valid_signature = utils_.VerifySignature(
    std::vector<unsigned char>(pre_prepare.digest().begin(), pre_prepare.digest().end()),
    std::vector<unsigned char>(pre_prepare.leader_signature().begin(), pre_prepare.leader_signature().end()),
    pre_prepare.replica_id()
  );
  
  if (!is_valid_signature) {
      std :: cerr << "Invalid signature in Pre-prepare message!" << std ::endl;
      return;
  }

  // If valid i.e, we didnot process another request with same view and sequence number, send Prepare message back to leader (collector)
  pbft :: PrepareRequest prepare_msg;
  prepare_msg.set_view_number(pre_prepare.view_number());
  prepare_msg.set_sequence_number(pre_prepare.sequence_number());
  prepare_msg.set_replica_id(replica_id_);
  prepare_msg.set_digest(pre_prepare.digest());

  // Sign Prepare message using private key
  std::vector<unsigned char> signature = utils_.SignMessage(computed_digest);
  prepare_msg.set_signature(signature.data(), signature.size());

  // send prepared to the leader.
  auto it = CLIENT_PORT_MAPPINGS.begin();
  std::advance(it, current_view_); 
  if (it != CLIENT_PORT_MAPPINGS.end()){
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
void Server ::HandlePrepare(const pbft :: PrepareRequest &prepare){
  // Validate and process Prepare message (e.g., check signature)
  // check if this is the 2f+1 prepares
  // std::unique_lock<std::mutex> lock(prepare_mutex_);
  if (std::vector<unsigned char>(prepare.digest().begin(), prepare.digest().end()) != digests_[prepare.sequence_number()]) {
  std::cout << "Invalid Digest Received in Prepare" << std::endl;
  return;
  }
  if (!prepare.is_aggregated()) {
    prepare_counts_[prepare.sequence_number()]++;
    std::cout << "non aggregated prepare from " << prepare.replica_id() << "increased prepare count now it is " << prepare_counts_[prepare.sequence_number()] << std::endl;
    prepare_signatures_[prepare.sequence_number()][prepare.replica_id()] = std::vector<unsigned char>(prepare.signature().begin(), prepare.signature().end());
    replicas_in_quorom_[prepare.sequence_number()].push_back(prepare.replica_id());

    if (prepare_counts_[prepare.sequence_number()] >= threshold_ && !waiting_for_prepares_[prepare.sequence_number()]) {
      
      if (!multicasted_aggregated_prepare_[prepare.sequence_number()]) {
        waiting_for_prepares_[prepare.sequence_number()] = true;
        // lock.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        // lock.lock();

        std::cout << "prepare threshold reached , inititating prepare Multicast." << std::endl;
        pbft::PrepareRequest aggregated_prepare;
        // now multicast this aggregated signature.
        aggregated_prepare.set_view_number(prepare.view_number());
        aggregated_prepare.set_sequence_number(prepare.sequence_number());
        aggregated_prepare.set_replica_id(replica_id_);
        aggregated_prepare.set_is_aggregated(true);
        aggregated_prepare.set_digest(prepare.digest());

        for (const auto& [replica_id, signature] : prepare_signatures_[prepare.sequence_number()]) {
            pbft::Signature* sig = aggregated_prepare.add_signatures();
            sig->set_replica_id(replica_id);
            sig->set_signature(signature.data(), signature.size());
        }

        pbft_.MulticastAggregatedPrepare(aggregated_prepare, replicas_in_quorom_[prepare.sequence_number()]);
        
        if (std::find(replicas_in_quorom_[prepare.sequence_number()].begin(),
                      replicas_in_quorom_[prepare.sequence_number()].end(),
                      replica_id_) != replicas_in_quorom_[prepare.sequence_number()].end()) {
            pbft_.ProcessAggregatedPrepare(aggregated_prepare, utils_, replica_id_, current_view_, digests_);
        }
        multicasted_aggregated_prepare_[prepare.sequence_number()] = true;
      }
      
    }
     
  }
  else {
      // This is an aggregated message, verify the aggregated signatures
      pbft_.ProcessAggregatedPrepare(prepare, utils_, replica_id_, current_view_, digests_);
    
  }
}

// Handle Commit message from a replica
grpc ::Status Server :: Commit(grpc::ServerContext *context, const pbft::CommitRequest *commit,
                               google::protobuf ::Empty *empty) {
   std::lock_guard<std::mutex> lock(commit_mutex_);
   HandleCommit(*commit);

   return grpc::Status::OK;
}

// Helper method to handle Commit phase logic
void Server::HandleCommit(const pbft::CommitRequest &commit) {  
  if (std::vector<unsigned char>(commit.digest().begin(), commit.digest().end()) != digests_[commit.sequence_number()]) {
    std::cout << "Invalid Digest Received in Commit" << std::endl;
    return;
  }

  if (!commit.is_aggregated()) {
    commit_counts_[commit.sequence_number()]++;
    std::cout <<"non aggregated commit from " << commit.replica_id() << " commit count now it is " << commit_counts_[commit.sequence_number()] << std::endl;
    commit_signatures_[commit.sequence_number()][commit.replica_id()] = std::vector<unsigned char>(commit.signature().begin(), commit.signature().end());
    //replicas_in_commit_quorom_[commit.sequence_number()].push_back(commit.replica_id());

    if (commit_counts_[commit.sequence_number()] == prepare_counts_[commit.sequence_number()]) {
      if (!multicasted_aggregated_commit_[commit.sequence_number()]) {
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

        pbft_.MulticastCommit(aggregated_commit, replicas_in_quorom_[commit.sequence_number()]);
        
        if (std::find(replicas_in_quorom_[commit.sequence_number()].begin(),
                      replicas_in_quorom_[commit.sequence_number()].end(),
                      replica_id_) != replicas_in_quorom_[commit.sequence_number()].end()) {
            ProcessAggregatedCommit(aggregated_commit);
        }
        multicasted_aggregated_commit_[commit.sequence_number()] = true;
      }
      else {
        std::cout << "Received commit after multicast from " << commit.replica_id() << std::endl;
      }
    }
  }
  else {
    ProcessAggregatedCommit(commit);
  }
}

void Server::ProcessAggregatedCommit(const pbft::CommitRequest &commit) {
  std::cout << "processing aggregated commit from " << commit.replica_id() << "\n";
  bool all_signatures_valid = true;
  for (const auto& sig : commit.signatures()) {
      bool is_valid = utils_.VerifySignature(
          std::vector<unsigned char>(commit.digest().begin(), commit.digest().end()),
          std::vector<unsigned char>(sig.signature().begin(), sig.signature().end()),
          sig.replica_id()
      );
      if (!is_valid) {
          all_signatures_valid = false;
          std::cerr << "Invalid signature from replica " << sig.replica_id() << " in aggregated Commit message!" << std::endl;
          break;
      }
  }

  if (!all_signatures_valid) {
      std::cerr << "Invalid signature(s) in aggregated Commit message!" << std::endl;
      return;
  }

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

    ExecuteTransaction(operation.substr(0,1), operation.substr(1,1), std::stoi(operation.substr(2)));
    executed_sequence_numbers_.insert(commit.sequence_number());

    pbft::RespondRequest request_response;
    request_response.set_sequence_number(commit.sequence_number());
    request_response.set_view_number(current_view_);
    request_response.set_replica_id(replica_id_);
    request_response.set_response_status("executed");
    pbft_.RespondToClient(request_response);
  }
  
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