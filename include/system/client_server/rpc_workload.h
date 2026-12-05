#pragma once

#include <map>
#include <string>

namespace rrl::system::client_server {

int run_rpc_server(const std::map<std::string, std::string>& options);
int run_rpc_client(const std::map<std::string, std::string>& options);

}  // namespace rrl::system::client_server
