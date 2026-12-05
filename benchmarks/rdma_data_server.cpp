#include "system/disaggregated/rdma_data_server.h"
#include "common/config_parse.h"
#include <iostream>
#include <stdexcept>
#include <string>

int main(int argc, char** argv) {
    try {
        std::string config;
        std::uint16_t port = 0;
        if ((argc - 1) % 2) throw std::invalid_argument("data_server --config file [--port port]");
        for (int i = 1; i < argc; i += 2) {
            const std::string key = argv[i];
            if (key == "--config" && config.empty()) config = argv[i + 1];
            else if (key == "--port" && !port) {
                const auto value = rrl::parse_unsigned(argv[i + 1], key);
                if (!value || value > 65535) throw std::invalid_argument("port bounds");
                port = static_cast<std::uint16_t>(value);
            } else throw std::invalid_argument("unknown/duplicate data server argument");
        }
        if (config.empty()) throw std::invalid_argument("--config required");
        return rrl::system::disaggregated::run_rdma_data_server(config, port);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 2;
    }
}
