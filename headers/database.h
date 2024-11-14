#ifndef DATABASE_H
#define DATABASE_H

#include <vector>
#include <string>
#include <iostream>
#include <list>
#include <set>
#include <chrono>
#include <map>
#include <shared_mutex>

struct Transaction{
    std::string sender;
    std::string receiver;
    int amount;
    std::string txn_id;
    std::chrono::system_clock::time_point creation_time;
    std::chrono::system_clock::time_point commit_time;
    int64_t start_time;

    Transaction(const std::string& sender_name, const std::string& receiver_name, int amt, const std::string& transaction_id = "");
    void setCommitTime() {
        commit_time = std::chrono::system_clock::now();
    }
    std::string generate_uuid();
};

struct Database{
    std::map<std::string, int> balances;
    std::list<Transaction> transactionBlocks;
    std::list<std::list<Transaction>> datastore;
    std::string server_id;
    mutable std::shared_mutex mutex;
    Database(const std::string& replica_id);
    void reset();
};
#endif // DATABASE_H