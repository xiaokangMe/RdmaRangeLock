#pragma once
#include "txn/attempt_window.h"
#include <memory>
namespace rrl::rpc {
std::unique_ptr<RemoteRequests> serve(const WorkloadConfig&,bool warm,bool wide,const char* host);
int client(int fd);
}
