#include "client.h"

// Constructor: Initializes the gRPC stub using the provided channel
Client::Client(std::shared_ptr<grpc::Channel> channel)
    : stub_(pbft::PBFTService::NewStub(channel)) {}

bool Client::RepliesReceived(int64_t& sequenceNum) {
    if (received_replies_.find(sequenceNum) != received_replies_.end())
        return true;
    return false;
}

// Method to send a request to the primary replica (server)
int64_t Client::SendRequest(const std::string& client_id, const std::string& operation, const int64_t& timestamp, const std::string& signature, bool view_change) {
    pbft::Request request;
    request.set_client_id(client_id);
    request.set_operation(operation);
    request.set_timestamp(timestamp);
    request.set_signature(signature);
    if (view_change){
        request.set_view_change(true);
    }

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

std::string Client::PrintStatus(int& seqnum) {
    pbft::StatusRequest request;
    pbft::StatusResponse response;
    grpc::ClientContext context;
    request.set_sequence_number(seqnum);

    grpc::Status status = stub_->PrintStatus(&context, request, &response);
    if(status.ok()){
        return response.pbft_status();
    }
    else{
        std::cerr << "RPC failed: " << status.error_message() << std::endl;
        return "Status Fetch Failed\n";
    }

}

std::string Client::PrintLog() {
    google::protobuf::Empty request;
    grpc::ClientContext context;
    pbft::LogResponse response;
    
    grpc::Status status = stub_->PrintLog(&context, request, &response);
    
    if (status.ok()) {
        return response.log();
    } else {
        std::cerr << "RPC failed: " << status.error_message() << std::endl;
        return "Failed to get log";
    }
}

void Client::Latency() {
    pbft:: LatencyRequest request;
    pbft:: LatencyResponse response;
    grpc::ClientContext context;
    grpc::Status status = stub_->Latency(&context, request, &response);
    if (status.ok()) {
        std::cout << "Latency: " << response.latency() << std::endl;
        std::string latency_str = response.latency();
        latency_str.erase(latency_str.find(" ms."));
        float latency_value = std::stof(latency_str);
        float throughput = 1.000f / latency_value;
        std::cout << "Throughput: " << throughput * 1000 << " Txns/second." << std::endl;
    }
    else {
        std::cout << "Latency: Error fetching latency" << std::endl;
    }
}

std::string Client::PrintDB() {
    google::protobuf::Empty request;
    grpc::ClientContext context;
    pbft::DBResponse response;
    grpc::Status status = stub_->PrintDB(&context, request, &response);

    if (status.ok()) {
        std::stringstream result;

        
        for (int i = 0; i < 10; ++i) {
            std::string field_name = std::string(1, 'A' + i);  // 'A', 'B', ..., 'J'
            auto field = response.GetDescriptor()->FindFieldByName(field_name);
            
            if (field) {
                int64_t value = response.GetReflection()->GetInt64(response, field);
                
                if (!result.str().empty()) {
                    result << " || ";  
                }
                result << field_name << ": " << value;
            }
        }

        return result.str();
    } else {
        std::cerr << "RPC failed: " << status.error_message() << std::endl;
        return "Status Fetch Failed\n";
    }
}

// Method to handle receiving replies from replicas after execution

grpc::Status Client::Respond(grpc::ServerContext* context, const pbft::RespondRequest* request, google::protobuf::Empty* empty) {
    std::cout << "Received response from replica for client: " << request->replica_id() << std::endl;
    std::cout << "Result: " << request->response_status() << std::endl;

    if (request->response_status() == "executed") {
        int sequence_number = request->sequence_number();

        {
            if (replies_count_[sequence_number] >= 3) {
                received_replies_.insert(sequence_number);
            } else {
                replies_count_[sequence_number]++;
            }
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

   CSV csv;
   csv.ProcessCSV();


   return 0;
}