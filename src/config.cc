#include "config.h"

std::string REPLICA_ID;
std::map<std::string, std::string> REPLICA_PRIVATE_KEYS;
std::map<std::string, int> CLIENT_PORT_MAPPINGS = {
    {"S1", 8000},
    {"S2", 8001},
    {"S3", 8002},
    {"S4", 8003},
    {"S5", 8004},
    {"S6", 8005},
    {"S7", 8006}
};
std::map<Status, std::string> STATUS_TO_STRING = {
    {Status::PREPREPARED, "Pre-Prepared"},
    {Status::PREPARED, "Prepared"},
    {Status::COMMITED, "Commited"},
    {Status::EXECUTED, "Executed"},
    {Status::OFFLINE, "Offline"}
};
std::set<int> received_replies_;
std::map<int, int> replies_count_;
std::atomic<int> current_view{0};