#include "client.h"
#include <iostream>
#include <future>

// Constructor: Initializes the gRPC stub using the provided channel
Client::Client(std::shared_ptr<grpc::Channel> channel)
    : stub_(pbft::PBFTService::NewStub(channel)) {}

bool Client::RepliesReceived(int64_t& sequenceNum) {
    if (received_replies_.find(sequenceNum) != received_replies_.end())
        return true;
    return false;
}

// Method to send a request to the primary replica (server)
int64_t Client::SendRequest(const std::string& client_id, const std::string& operation, const int64_t& timestamp, const std::string& signature) {
    pbft::Request request;
    request.set_client_id(client_id);
    request.set_operation(operation);
    request.set_timestamp(timestamp);
    request.set_signature(signature);

    pbft::Reply reply;
    grpc::ClientContext context;
    grpc::Status status = stub_->SendRequest(&context, request, &reply);

    if (status.ok()) {
        return reply.sequence_number();
    } else {
        std::cerr << "RPC failed: " << status.error_message() << std::endl;
        return -1;
    }
}

// Method to handle receiving replies from replicas after execution
grpc::Status Client::Respond(grpc::ServerContext* context, const pbft::RespondRequest* request, google::protobuf::Empty* empty) {
    
   std::cout << "Received response from replica for client: " << request->replica_id() << std::endl;
   std::cout << "Result: " << request->response_status() << std::endl;

   if (request->response_status() == "executed") {
       int sequence_number = request->sequence_number();  
       if (replies_count_[sequence_number] >= 3) {
           received_replies_.insert(sequence_number);
       } else {
           replies_count_[sequence_number]++;
       }
   }

   return grpc::Status::OK; 
}

// Method to start the gRPC server on the client side
void Client::StartServer(const std::string& address) {
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address, grpc::InsecureServerCredentials());
    builder.RegisterService(this);  // Register this class as the service implementation

    auto server = builder.BuildAndStart();
    std::cout << "Client listening on " << address << std::endl;
    
    server->Wait();  // Block and wait for incoming RPCs
}

// Main function that sends a request and listens for responses
int main(int argc, char** argv) {
    

   std :: string port = "8000";  
   std :: string client_id = "A";

   // Create a channel connecting to the server (replica)
   Client client(grpc::CreateChannel("localhost:" + port,
                                      grpc ::InsecureChannelCredentials()));

   // Start a thread for listening on port 5050 for responses from replicas
   std :: thread server_thread([&client]() { 
       client.StartServer("0.0.0.0:5050"); 
   });

   // Example operation details
   std :: string operation = "AB1";
   int64_t timestamp = 
       std :: chrono :: system_clock :: now().time_since_epoch() /
       std :: chrono :: milliseconds(1);

   // Placeholder signature 
   std :: string signature = client_id;

   // Send request and receive result from server
    int64_t result = client.SendRequest(client_id,
                                             operation,
                                             timestamp,
                                             signature);
    std :: this_thread :: sleep_for(std :: chrono :: milliseconds(500));


    if (client.RepliesReceived(result)) {

               std :: cout << "Received f+1 replies for sequence number: "
                           << result <<std ::endl;
    }

//    if (result != -1) {
//        int64_t sequenceNum = result;
//        while (true) {
//            // Wait briefly before checking received replies
//            std :: this_thread :: sleep_for(std :: chrono :: milliseconds(500));

//            if (client.RepliesReceived(sequenceNum)) {

//                std :: cout << "Received f+1 replies for sequence number: "
//                            << sequenceNum <<std ::endl;
//                break;

//            } else { 
//                // Multicast the request again if not enough replies are received
//                MulticastRequest(client_id, operation, timestamp, signature); 
//            }
//        }
//    }

   server_thread.join();

   return 0;
}