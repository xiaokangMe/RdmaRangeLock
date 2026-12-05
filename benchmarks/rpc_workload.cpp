#include "system/client_server/rpc_workload.h"

#include <iostream>
#include <map>
#include <stdexcept>
#include <string>

namespace {
std::map<std::string, std::string> parse_options(int argc, char** argv) {
    std::map<std::string, std::string> result;
    for (int i = 1; i < argc; ++i) {
        const std::string key(argv[i]);
        if (key.rfind("--", 0) != 0 || i + 1 >= argc)
            throw std::invalid_argument("options must be --name value");
        if (!result.emplace(key.substr(2), argv[++i]).second)
            throw std::invalid_argument("duplicate option: " + key);
    }
    return result;
}
}  // namespace

int main(int argc, char** argv) {
    try {
        const auto options = parse_options(argc, argv);
        const auto role_it = options.find("role");
        if (role_it == options.end()) throw std::invalid_argument("missing --role");
        if (role_it->second == "server") return rrl::system::client_server::run_rpc_server(options);
        if (role_it->second == "client") return rrl::system::client_server::run_rpc_client(options);
        throw std::invalid_argument("--role must be server or client");
    } catch (const std::exception& error) {
        std::cerr << "rpc_workload: " << error.what() << '\n';
        return 2;
    }
}
