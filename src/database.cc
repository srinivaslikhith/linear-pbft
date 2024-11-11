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
        {"S1", 10},
        {"S2", 10},
        {"S3", 10},
        {"S4", 10},
        {"S5", 10},
        {"S6", 10},
        {"S7", 10},
    };
}