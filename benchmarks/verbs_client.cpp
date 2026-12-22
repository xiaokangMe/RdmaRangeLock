#include "system/client_server/verbs_rpc.h"
#include <cstdlib>
int main(int argc,char** argv) {
    if(argc!=2)return 2;
    return rrl::rpc::client(std::stoi(argv[1]));
}
