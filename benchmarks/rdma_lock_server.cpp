#include "system/disaggregated/lock_server.h"
#include <iostream>
int main(int argc, char** argv) {
    try { return rrl::system::disaggregated::run_rdma_lock_server(argc, argv); }
    catch (const std::exception& error) {
        std::cerr << error.what() << "\n";
        return 2;
    }
}
