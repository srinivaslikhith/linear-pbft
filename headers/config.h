// config.h
#ifndef CONFIG_H
#define CONFIG_H

#include <string>
#include <map>
#include <set>
#include <shared_mutex>
#include <atomic>

extern std::string REPLICA_ID;
extern std::map<std::string, std::string> REPLICA_PRIVATE_KEYS;
extern std::map<std::string, int> CLIENT_PORT_MAPPINGS;
enum class Status {
    OFFLINE,
    PREPREPARED,
    PREPARED,
    COMMITED,
    EXECUTED
};
extern std::map<Status, std::string> STATUS_TO_STRING;
extern std::set<int> received_replies_;
extern std::map<int, int> replies_count_;
extern std::atomic<int> current_view;
#endif // CONFIG_H