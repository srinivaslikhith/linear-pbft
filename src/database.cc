#include "database.h"
#include <uuid/uuid.h>


// generate uuid
std::string Transaction::generate_uuid() {
    uuid_t uuid;
    uuid_generate_time(uuid);
    char uuid_str[37];
    uuid_unparse(uuid, uuid_str);
    return std::string(uuid_str);
}

// Transaction COnstructor
Transaction::Transaction(const std::string& sender_name, const std::string& receiver_name, int amt, const std::string& transaction_id)
    : sender(sender_name),
      receiver(receiver_name),
      amount(amt),
      txn_id(transaction_id.empty() ? generate_uuid() : transaction_id),
      creation_time(std::chrono::system_clock::now())
{}

Database::Database(const std::string& id) {
    server_id = id;
    balances = {
        {"A", 10},
        {"B", 10},
        {"C", 10},
        {"D", 10},
        {"E", 10},
        {"F", 10},
        {"G", 10},
        {"H", 10},
        {"I", 10},
        {"J", 10}
    };
}

void Database::reset() {
    // Reset balances to initial values
    balances = {
        {"A", 10},
        {"B", 10},
        {"C", 10},
        {"D", 10},
        {"E", 10},
        {"F", 10},
        {"G", 10},
        {"H", 10},
        {"I", 10},
        {"J", 10}
    };
    transactionBlocks.clear();
    datastore.clear();
}