#include "client.h"

std::mutex mtx_;
std::condition_variable cv_;
bool view_change_initiated_ = false;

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

void Client::Flush() {
    received_replies_.clear();
    replies_count_.clear();
    current_view = 0;
    grpc::ClientContext context;
    google::protobuf::Empty empty1;
    google::protobuf::Empty empty2;
    grpc::Status status = stub_->Flush(&context, empty1, &empty2);

    if (status.ok()) {
        std::cout << "Reset Success" << std::endl;
    }
    else
        std::cerr << "Failed to reset" <<std::endl;
}

void Client::setInactive(const std::string& server) {
    
    grpc::ClientContext context;
    google::protobuf::Empty empty1;
    google::protobuf::Empty empty2;
    grpc::Status status = stub_->SetInactive(&context, empty1, &empty2);

    if (status.ok()) {
        std::cout << server << "is set Inactive" << std::endl;
    }
    else
        std::cerr << "Failed to disconnect" <<std::endl;
}

void Client::setByzantine(const std::string& server) {
    
    grpc::ClientContext context;
    google::protobuf::Empty empty1;
    google::protobuf::Empty empty2;
    grpc::Status status = stub_->SetByzantine(&context, empty1, &empty2);

    if (status.ok()) {
        std::cout << server << "is set Byzantine" << std::endl;
    }
    else
        std::cerr << "Failed to set Byzantine" <<std::endl;
}

void CSV::CsvSetInactive(std::string& servers, std::vector<std::string>* activeServers) {
    servers = std::regex_replace(servers, std::regex("\\["), "");
    servers = std::regex_replace(servers, std::regex("\\]"), "");
    std::cout<<"entered CsvSetInactive " << servers << std::endl;
    std::istringstream iss(servers);
    std::string server;
    while (std::getline(iss >> std::ws, server, ',')) { //populate active servers
        server = std::regex_replace(server, std::regex("^\\s+|\\s+$"), "");
        activeServers->push_back(server);
    }
    for (const auto& entry : CLIENT_PORT_MAPPINGS) { //send connects and disconnects accordingly
        
        if (std::find(activeServers->begin(), activeServers->end(), entry.first) == activeServers->end()) {
            Client connectionClient(grpc::CreateChannel("localhost:" + std::to_string(entry.second), grpc::InsecureChannelCredentials()));
            connectionClient.setInactive(entry.first);
        } 
    }

}

void CSV::CsvSetByzantine(std::string& servers, std::vector<std::string>* byzantineServers) {
    servers = std::regex_replace(servers, std::regex("\\["), "");
    servers = std::regex_replace(servers, std::regex("\\]"), "");
    std::cout<<"entered CsvSetByzantine " << servers << std::endl;
    std::istringstream iss(servers);
    std::string server;
    while (std::getline(iss >> std::ws, server, ',')) { //populate active servers
        server = std::regex_replace(server, std::regex("^\\s+|\\s+$"), "");
        byzantineServers->push_back(server);
    }
    for (const auto& entry : CLIENT_PORT_MAPPINGS) { //send connects and disconnects accordingly
        
        if (std::find(byzantineServers->begin(), byzantineServers->end(), entry.first) != byzantineServers->end()) {
            Client connectionClient(grpc::CreateChannel("localhost:" + std::to_string(entry.second), grpc::InsecureChannelCredentials()));
            connectionClient.setByzantine(entry.first);
        } 
    }

}

void MulticastViewChangeRequests(const std::string& client_id, const std::string& txn, 
                               const int64_t& timestamp) {
    std::vector<std::future<void>> futures;
    
    for (const auto& entry : CLIENT_PORT_MAPPINGS) {
        futures.push_back(std::async(std::launch::async, [&entry, &client_id, &txn, &timestamp]() {
            std::cout << "About to send view change request to " << entry.first << std::endl;
            
            Client client(grpc::CreateChannel(
                "localhost:" + std::to_string(entry.second),
                grpc::InsecureChannelCredentials()));
                
            try {
                std::cout << "Created channel for " << entry.first << std::endl;
                auto status = client.SendRequest(client_id, txn, timestamp, client_id, true);
                std::cout << "Completed sending to " << entry.first 
                          << " with status " << status << std::endl;
            }
            catch (const std::exception& e) {
                std::cerr << "Exception while sending to " << entry.first 
                         << ": " << e.what() << std::endl;
            }
        }));
    }
    
    // Wait for all sends to complete
    for (auto& future : futures) {
        future.get();
    }
    
    std::cout << "Completed parallel view change requests to all servers" << std::endl;
}

void CSV::CsvTxn(std::string& txn) {
    txn = std::regex_replace(txn, std::regex("\\("), "");
    txn = std::regex_replace(txn, std::regex("\\)"), "");
    txn = std::regex_replace(txn, std::regex(","), "");
    txn = std::regex_replace(txn, std::regex("\\s+"), "");

    int64_t timestamp = 
        std::chrono::system_clock::now().time_since_epoch() /
        std::chrono::milliseconds(1);

    std::string client_id = std::string(1, txn[0]);
    
    while (true) {
        // Use global current_view to determine primary
        std::string primary = "S" + std::to_string(current_view.load() + 1);
        
        std::cout << "Sending request to primary: " << primary << std::endl;
        Client TransactionClient(grpc::CreateChannel(
            "localhost:" + std::to_string(CLIENT_PORT_MAPPINGS.at(primary)), 
            grpc::InsecureChannelCredentials()));
            
        int64_t result = TransactionClient.SendRequest(client_id, txn, timestamp, client_id);
        
        std::unique_lock<std::mutex> lock(mtx_);
        
        // Wait for some time to collect replies
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        
        if (replies_count_[result] >= 3) {
            received_replies_.insert(result);
            std::cout << "Received f+1 replies for txn " << txn 
                      << ", sequence number: " << result 
                      << ", current view: " << current_view << std::endl;
            view_change_initiated_ = false;
            cv_.notify_all();
            break;
        }
        
       if (!view_change_initiated_) {
            std::cout << "Initiating view change for txn " << txn << std::endl;
            view_change_initiated_ = true;
            
            MulticastViewChangeRequests(client_id, txn, timestamp);
            
            // Wait for replies
            cv_.wait(lock, [this, result] {
                return received_replies_.count(result) > 0;
            });
        }
    }
}

bool CSV::InteractiveMenu() {
    int choice = 0;

    while (true) {
        std::cout << "Batch processed successfully.\n";
        std::cout << "Choose an option:\n";
        std::cout << "1. Continue to next batch\n";
        std::cout << "2. Exit\n";
        std::cout << "3. printLog\n";
        std::cout << "4. printStatus\n";
        std::cout << "5. printDB\n";
        std::cout << "6. performance\n";
        std::cout << "7. printView\n";
        
        std::cin >> choice;

        switch (choice) {
            case 1:
                for (const auto& entry : CLIENT_PORT_MAPPINGS) {
                    const std::string& serverName = entry.first;
                    int port = entry.second;
                    Client client(grpc::CreateChannel("localhost:" + std::to_string(port), grpc::InsecureChannelCredentials()));
                    std::cout << "Server: " << serverName << std::endl;
                    client.Flush();
                    std::cout << "Flushed Entire System" << std::endl;
                }
                return true;
            case 2:
                std::cout << "Exiting processing.\n";
                return false;
            case 3:
                std::cout << "Printing log...\n";
                // Call a function to print log here
                for (const auto& entry : CLIENT_PORT_MAPPINGS) {
                    const std::string& serverName = entry.first;
                    int port = entry.second;
                    Client client(grpc::CreateChannel("localhost:" + std::to_string(port), grpc::InsecureChannelCredentials()));
                    std::cout << "Server: " << serverName << std::endl;
                    std::string log = client.PrintLog();
                    std::cout << log << std::endl;
                }
                
                break;
            case 4:
                std::cout << "To Print Status enter the sequence number: ";
                int seqNum;
                std::cin >> seqNum;
                for (const auto& entry : CLIENT_PORT_MAPPINGS) {
                    const std::string& serverName = entry.first;
                    int port = entry.second;
                    Client client(grpc::CreateChannel("localhost:" + std::to_string(port), grpc::InsecureChannelCredentials()));
                    std::cout << "Server: " << serverName << std::endl;
                    std::string pbft_Status = client.PrintStatus(seqNum);
                    std::cout << pbft_Status << std::endl;
                }

                // Call a function to print DB here
                break;
            case 5:
                std::cout << "Printing datastore...\n";
                for (const auto& entry : CLIENT_PORT_MAPPINGS) {
                    const std::string& serverName = entry.first;
                    int port = entry.second;
                    Client client(grpc::CreateChannel("localhost:" + std::to_string(port), grpc::InsecureChannelCredentials()));
                    std::cout << "Server: " << serverName << std::endl;
                    std::string Datastore = client.PrintDB();
                    std::cout << Datastore << std::endl;
                }
                break;
            case 6:
                std::cout << "Printing performance...\n";
                // Call a function to print view here
                for (const auto& entry : CLIENT_PORT_MAPPINGS) {
                    const std::string& serverName = entry.first;
                    int port = entry.second;
                    Client client(grpc::CreateChannel("localhost:" + std::to_string(port), grpc::InsecureChannelCredentials()));
                    std::cout << "Server: " << serverName << std::endl;
                    client.Latency();
                }
                break;
            case 7:
                std::cout << "Printing View...\n";
                // Call a function to print performance here

                break;
            default:
                std::cout << "Invalid option. Please choose between 1 and 7.\n";
                break;
        }
    }
}

void CSV::ProcessCSV() {
    std::ifstream file(filename);
    std::string line;
    std::vector<std::string> activeServers, byzantineServers;
    std::unordered_map<std::string, std::vector<std::string>> client_transactions;

    if (!file.is_open()) {
        std::cerr << "Failed to open file: " << filename << std::endl;
        return;
    }

    bool in_batch = false;

    while (std::getline(file, line)) {
        std::istringstream linestream(line);
        std::string cell;
        std::vector<std::string> cells;

        // Split the line by double quotes to get individual cells
        while (std::getline(linestream, cell, '"')) {
            cells.push_back(cell);
        }

        if (cells.size() > 3) {
            // Process transactions of the previous batch
            if (in_batch) {
                ProcessBatchTransactions(client_transactions);
                client_transactions.clear();  // Clear after processing
                if (!InteractiveMenu()) {
                    return;
                }
            }

            // Start a new batch and initialize active and byzantine servers
            in_batch = true;
            activeServers.clear();
            byzantineServers.clear();
            CsvSetInactive(cells[3], &activeServers);
            CsvSetByzantine(cells[5], &byzantineServers);

            // Add first transaction in this new batch
            std::string client_id = std::string(1, cells[1][1]);
            client_transactions[client_id].push_back(cells[1]);
        } else if (in_batch && cells.size() <= 3) {
            // Collect transactions by client ID for the current batch
            std::string client_id = std::string(1, cells[1][1]);
            client_transactions[client_id].push_back(cells[1]);
            std::cout<<"added txn "<< cells[1] << " to batch.\n";
        }
    }

    // Process any remaining transactions after the last batch
    if (in_batch) {
        ProcessBatchTransactions(client_transactions);
        InteractiveMenu();
    }
}

void CSV::ProcessBatchTransactions(std::unordered_map<std::string, std::vector<std::string>>& client_transactions) {
    std::vector<std::thread> threads;

    for (auto& pair : client_transactions) {
        threads.emplace_back([this, pair]() {
            for (auto& txn : pair.second) {
                std::string txn_copy = txn;
                CsvTxn(txn_copy);
            }
        });
    }

    for (auto& thread : threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}