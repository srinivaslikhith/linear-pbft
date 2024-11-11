// config.h
#ifndef CONFIG_H
#define CONFIG_H

#include <string>
#include <map>

extern std::string REPLICA_ID;
extern std::map<std::string, std::string> REPLICA_PRIVATE_KEYS;
extern std::map<std::string, int> CLIENT_PORT_MAPPINGS;

#endif // CONFIG_H