cmake_minimum_required(VERSION 3.10)

project(linear_pbft)

find_package(gRPC REQUIRED)
find_package(Protobuf REQUIRED)
find_package(OpenSSL REQUIRED)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Include directories for headers
include_directories(${Protobuf_INCLUDE_DIRS} ${gRPC_INCLUDE_DIRS} ${OPENSSL_INCLUDE_DIR} proto/headers headers)

# Path to your .proto files and generated sources
set(PROTO_SRC
    proto/src/pbft.pb.cc     
    proto/src/pbft.grpc.pb.cc    
)

# Add the client executable
add_executable(client src/client.cc ${PROTO_SRC} src/client_helper.cc src/config.cc)
target_link_libraries(client 
    ${Protobuf_LIBRARIES} 
    gRPC::grpc++ 
    OpenSSL::SSL 
    OpenSSL::Crypto
)

# Add the server executable
add_executable(server src/server.cc ${PROTO_SRC} src/config.cc src/pbft.cc src/database.cc src/utils.cc)
target_link_libraries(server 
    ${Protobuf_LIBRARIES} 
    gRPC::grpc++ 
    OpenSSL::SSL 
    OpenSSL::Crypto
)

# Copy the CSV file to the build directory
add_custom_command(TARGET client POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy
    ${CMAKE_SOURCE_DIR}/files/transactions.csv
    ${CMAKE_BINARY_DIR}/files/transactions.csv
)

add_custom_command(TARGET server POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy
    ${CMAKE_SOURCE_DIR}/files/transactions.csv
    ${CMAKE_BINARY_DIR}/files/transactions.csv
)