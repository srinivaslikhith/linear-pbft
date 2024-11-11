#include "utils.h"
#include <iostream>
#include <fstream>
#include <sstream>
#include <openssl/evp.h>
#include <openssl/sha.h>

Utils::Utils(const std::string& replica_id) : replica_id_(replica_id), private_key_(nullptr) {
    InitializeOpenSSL();
    GenerateKeyPair();
    for (const auto& [id, port] : CLIENT_PORT_MAPPINGS) {
            public_keys_[id] = nullptr;
    }
    LoadPublicKeys();
    
}

Utils::~Utils() {
    if (private_key_) {
        EVP_PKEY_free(private_key_);
    }
    for (auto& pair : public_keys_) {
        EVP_PKEY_free(pair.second);
    }
    CleanupOpenSSL();
    DeletePublicKeyFile();
}

void Utils::InitializeOpenSSL() {
    OpenSSL_add_all_algorithms();
    ERR_load_crypto_strings();
}

void Utils::CleanupOpenSSL() {
    EVP_cleanup();
    ERR_free_strings();
}

void Utils::GenerateKeyPair() {
    EVP_PKEY_CTX* ctx = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, nullptr);
    if (!ctx || EVP_PKEY_keygen_init(ctx) <= 0 || EVP_PKEY_CTX_set_rsa_keygen_bits(ctx, 2048) <= 0) {
        std::cerr << "Error initializing keygen context" << std::endl;
        EVP_PKEY_CTX_free(ctx);
        exit(1);
    }

    if (EVP_PKEY_keygen(ctx, &private_key_) <= 0) {
        std::cerr << "Error generating RSA key pair" << std::endl;
        EVP_PKEY_CTX_free(ctx);
        exit(1);
    }
    EVP_PKEY_CTX_free(ctx);

    // Save public key to file
    std::ofstream pubkey_file("public_key_" + replica_id_ + ".pem", std::ios::out | std::ios::binary);
    if (!pubkey_file.is_open()) {
        std::cerr << "Error opening public key file for writing" << std::endl;
        exit(1);
    }
    
    BIO* bio = BIO_new(BIO_s_mem());
    PEM_write_bio_PUBKEY(bio, private_key_);
    
    char* pem_key;
    long pem_size = BIO_get_mem_data(bio, &pem_key);
    pubkey_file.write(pem_key, pem_size);
    
    BIO_free(bio);
    pubkey_file.close();
}

void Utils::LoadPublicKeys() {
    for (const auto& [id, port] : CLIENT_PORT_MAPPINGS) {
        std::ifstream pubkey_file("public_key_" + id + ".pem", std::ios::in | std::ios::binary);
        if (!pubkey_file.is_open()) {
            std::cerr << "Error opening public key file for replica " << id << std::endl;
            continue;
        }
        
        std::string pem_str((std::istreambuf_iterator<char>(pubkey_file)),
                                std::istreambuf_iterator<char>());
        pubkey_file.close();

        BIO* bio = BIO_new_mem_buf(pem_str.c_str(), -1);
        EVP_PKEY* public_key = PEM_read_bio_PUBKEY(bio, nullptr, nullptr, nullptr);
        if (!public_key) {
            std::cerr << "Error reading public key for replica " << id << std::endl;
            BIO_free(bio);
            continue;
        }
        
        public_keys_[id] = public_key;
        BIO_free(bio);
    }
}

std::vector<unsigned char> Utils::ComputeDigest(const std::string& message) {
    unsigned char hash[EVP_MAX_MD_SIZE];
    unsigned int hash_len;
    
    EVP_MD_CTX* mdctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(mdctx, EVP_sha256(), nullptr);
    EVP_DigestUpdate(mdctx, message.c_str(), message.length());
    EVP_DigestFinal_ex(mdctx, hash, &hash_len);
    EVP_MD_CTX_free(mdctx);
    
    return std::vector<unsigned char>(hash, hash + hash_len);
}

std::vector<unsigned char> Utils::SignMessage(const std::vector<unsigned char>& message) {
    size_t sig_len;
    unsigned char* signature = nullptr;

    EVP_MD_CTX* mdctx = EVP_MD_CTX_new();
    EVP_DigestSignInit(mdctx, nullptr, EVP_sha256(), nullptr, private_key_);

    EVP_DigestSignUpdate(mdctx, message.data(), message.size());
    EVP_DigestSignFinal(mdctx, nullptr, &sig_len);

    signature = new unsigned char[sig_len];
    EVP_DigestSignFinal(mdctx, signature, &sig_len);

    std::vector<unsigned char> result(signature, signature + sig_len);
    delete[] signature;
    EVP_MD_CTX_free(mdctx);

    return result;
}

bool Utils::VerifySignature(const std::vector<unsigned char>& digest, const std::vector<unsigned char>& signature, const std::string& replica_id) {
    auto it = public_keys_.find(replica_id);
    if (it->second == nullptr) {
        std::cerr << "Public key not found for replica " << replica_id << "Reloading: [|||||   ]"<< std::endl;
        LoadPublicKeys();
    }

    EVP_MD_CTX* mdctx = EVP_MD_CTX_new();
    EVP_DigestVerifyInit(mdctx, nullptr, EVP_sha256(), nullptr, it->second);

    EVP_DigestVerifyUpdate(mdctx, digest.data(), digest.size());
    bool is_valid = EVP_DigestVerifyFinal(mdctx, signature.data(), signature.size()) == 1;
    EVP_MD_CTX_free(mdctx);

    return is_valid;
}

void Utils::DeletePublicKeyFile() {
    std::string filename = "public_key_" + replica_id_ + ".pem";
    if (std::remove(filename.c_str()) != 0) {
        std::cerr << "Error deleting public key file for replica " << replica_id_ << std::endl;
    } else {
        std::cout << "Public key file deleted for replica " << replica_id_ << std::endl;
    }
}