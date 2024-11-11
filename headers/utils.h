#ifndef UTILS_H
#define UTILS_H

#include <string>
#include <vector>
#include <map>
#include "config.h"
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/err.h>

class Utils {
public:
    explicit Utils(const std::string& replica_id);
    ~Utils();

    std::vector<unsigned char> ComputeDigest(const std::string& message);
    std::vector<unsigned char> SignMessage(const std::vector<unsigned char>& message);
    bool VerifySignature(const std::vector<unsigned char>& message, const std::vector<unsigned char>& signature, const std::string& replica_id);
    void GenerateKeyPair();
    void LoadPublicKeys();
    void DeletePublicKeyFile();

private:
    std::string replica_id_;
    EVP_PKEY* private_key_;
    std::map<std::string, EVP_PKEY*> public_keys_;
    void InitializeOpenSSL();
    void CleanupOpenSSL();
};

#endif // UTILS_H