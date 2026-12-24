// Private two-host RoCE benchmark, homogeneous little-endian x86-64.
// TCP is only used to bootstrap RC QPs. Each worker has one outstanding
// logical request. Loss/timeouts invalidate the run, never replay a write.
#include "system/client_server/verbs_rpc.h"
#include <infiniband/verbs.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <cmath>
#include <atomic>
#include <mutex>
#include <vector>
#include <memory>

namespace rrl::rpc {
namespace {
using Clock=std::chrono::steady_clock;
using U=std::uint64_t;
U nanos(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count();
}
void check(bool ok,const char* what) {
    if(!ok) throw std::runtime_error(std::string("verbs RPC: ")+what);
}
struct Config {
    U magic=0x52524c5250430002ULL, threads,keys,txns,seed,range,wide,phases,legacy;
    double theta;
};
struct Address { ibv_gid gid; unsigned qpn,psn; };
enum Kind : U { Start=1, Scan, Insert, Result, Stop, Summary };
struct Msg {
    U kind=0,seq=0,id=0,key=0,end=0,value=0,extra=0,anchor=0;
};
static_assert(sizeof(Msg)==64);
template<class T> void control(int fd,T& data,bool write) {
    auto* b=reinterpret_cast<char*>(&data);
    for(size_t left=sizeof(T);left;) {
        auto n=write ? send(fd,b,left,MSG_NOSIGNAL) : recv(fd,b,left,0);
        if(n<0 && errno==EINTR)continue;
        check(n>0,"bootstrap I/O");
        left-=n;b+=n;
    }
}
void timeout(int fd) {
    timeval t{90,0};
    for(int opt:{SO_RCVTIMEO,SO_SNDTIMEO})
        check(!setsockopt(fd,SOL_SOCKET,opt,&t,sizeof(t)),"socket timeout");
}
struct Device {
    ibv_context* ctx=nullptr;
    ibv_pd* pd=nullptr;
    ibv_gid gid{};
    Device() {
        int n=0;
        auto list=ibv_get_device_list(&n);
        for(int i=0;i<n;++i)
            if(!strcmp(ibv_get_device_name(list[i]),"mlx5_0"))ctx=ibv_open_device(list[i]);
        if(list)ibv_free_device_list(list);
        check(ctx && !ibv_query_gid(ctx,1,3,&gid),"mlx5_0 port 1 GID 3");
        pd=ibv_alloc_pd(ctx);
        check(pd,"PD");
    }
    ~Device(){ ibv_dealloc_pd(pd);ibv_close_device(ctx); }
};
struct alignas(64) Channel {
    ibv_qp* qp=nullptr;
    ibv_cq *rx=nullptr,*tx=nullptr;
    ibv_mr* mr=nullptr;
    Msg buf{};
    U seq=0,phase=0,last_id=0,commits=0,service=0;
    Clock::time_point received;
    ~Channel(){
        if(qp)ibv_destroy_qp(qp);
        if(mr)ibv_dereg_mr(mr);
        if(rx)ibv_destroy_cq(rx);
        if(tx)ibv_destroy_cq(tx);
    }
    void post() {
        ibv_sge s{reinterpret_cast<uintptr_t>(&buf),sizeof(buf),mr->lkey};
        ibv_recv_wr w{},*bad=nullptr;
        w.sg_list=&s;w.num_sge=1;
        check(!ibv_post_recv(qp,&w,&bad),"post receive");
    }
    void setup(Device& d,int fd) {
        rx=ibv_create_cq(d.ctx,8,nullptr,nullptr,0);
        tx=ibv_create_cq(d.ctx,8,nullptr,nullptr,0);
        mr=ibv_reg_mr(d.pd,&buf,sizeof(buf),IBV_ACCESS_LOCAL_WRITE);
        check(rx && tx && mr,"CQ/MR");
        ibv_qp_init_attr init{};
        init.send_cq=tx;init.recv_cq=rx;init.qp_type=IBV_QPT_RC;
        init.cap={8,8,1,1,sizeof(Msg)};
        qp=ibv_create_qp(d.pd,&init);
        check(qp,"RC queue pair");
        ibv_qp_attr a{};
        a.qp_state=IBV_QPS_INIT;a.port_num=1;
        check(!ibv_modify_qp(qp,&a,IBV_QP_STATE|IBV_QP_PORT|IBV_QP_PKEY_INDEX|IBV_QP_ACCESS_FLAGS),"INIT");
        Address local{d.gid,qp->qp_num,static_cast<unsigned>(Clock::now().time_since_epoch().count()&0xffffff)},peer{};
        control(fd,local,true);control(fd,peer,false);
        a.qp_state=IBV_QPS_RTR;a.path_mtu=IBV_MTU_1024;
        a.dest_qp_num=peer.qpn;a.rq_psn=peer.psn;a.min_rnr_timer=12;
        a.ah_attr.is_global=1;a.ah_attr.port_num=1;
        a.ah_attr.grh.dgid=peer.gid;a.ah_attr.grh.sgid_index=3;a.ah_attr.grh.hop_limit=8;
        check(!ibv_modify_qp(qp,&a,IBV_QP_STATE|IBV_QP_AV|IBV_QP_PATH_MTU|IBV_QP_DEST_QPN|
            IBV_QP_RQ_PSN|IBV_QP_MAX_DEST_RD_ATOMIC|IBV_QP_MIN_RNR_TIMER),"RTR");
        a.qp_state=IBV_QPS_RTS;a.timeout=18;a.retry_cnt=7;a.rnr_retry=7;a.sq_psn=local.psn;
        check(!ibv_modify_qp(qp,&a,IBV_QP_STATE|IBV_QP_TIMEOUT|IBV_QP_RETRY_CNT|
            IBV_QP_RNR_RETRY|IBV_QP_SQ_PSN|IBV_QP_MAX_QP_RD_ATOMIC),"RTS");
        post();
    }
    void wait(ibv_cq* cq) {
        auto start=Clock::now();
        ibv_wc wc{};
        for(unsigned i=1;;++i) {
            int n=ibv_poll_cq(cq,1,&wc);
            if(n==1)break;
            check(n==0,"poll CQ");
            if(!(i&65535))check(Clock::now()-start<std::chrono::seconds(90),"CQ timeout");
        }
        check(wc.status==IBV_WC_SUCCESS,ibv_wc_status_str(wc.status));
        if(cq==rx)check(wc.byte_len==sizeof(Msg),"receive length");
    }
    void put(Msg m) {
        ibv_sge s{reinterpret_cast<uintptr_t>(&m),sizeof(m),0};
        ibv_send_wr w{},*bad=nullptr;
        w.sg_list=&s;w.num_sge=1;w.opcode=IBV_WR_SEND;
        w.send_flags=IBV_SEND_SIGNALED|IBV_SEND_INLINE;
        check(!ibv_post_send(qp,&w,&bad),"post send");
        wait(tx);
    }
    Msg get(){wait(rx);auto m=buf;post();return m;}
};
struct Session {
    Device device;
    std::unique_ptr<Channel[]> lanes;
    void setup(int fd,size_t n) {
        lanes=std::make_unique<Channel[]>(n);
        for(size_t i=0;i<n;++i)lanes[i].setup(device,fd);
    }
};

struct Server final : RemoteRequests, Session {
    std::mutex output;
    Server(const WorkloadConfig& c,bool warm,bool wide,const char* host) {
        check(c.kind==WorkloadKind::YcsbE && (c.insert_placement==InsertPlacement::HotUnique || c.insert_placement==InsertPlacement::HotUniqueLegacy) &&
              c.scan_proportion==0.95 && c.threads<=64 && c.threads && c.duration_seconds &&
              c.request_distribution=="zipfian","expected timed eleven-protocol config");
        int fd=socket(AF_INET,SOCK_STREAM,0);
        check(fd>=0,"control socket");
        timeout(fd);
        sockaddr_in dst{};
        dst.sin_family=AF_INET;dst.sin_port=htons(19662);
        check(inet_pton(AF_INET,host,&dst.sin_addr)==1 &&
              !connect(fd,reinterpret_cast<sockaddr*>(&dst),sizeof(dst)),"client bootstrap connect");
        Config hello{};
        hello.threads=c.threads;hello.keys=c.key_count;hello.txns=c.transaction_count;
        hello.legacy=c.insert_placement==InsertPlacement::HotUniqueLegacy;
        hello.seed=c.seed;hello.range=c.range_length;hello.wide=wide;
        hello.phases=warm?2:1;hello.theta=c.zipf_theta;
        control(fd,hello,true);
        setup(fd,c.threads);
        U ready=0;control(fd,ready,false);close(fd);
        check(ready==hello.magic,"peer not ready");
        remote_requests=this;
    }
    ~Server() override {remote_requests=nullptr;}
    void begin(size_t i) override {
        auto& q=lanes[i];
        q.commits=q.service=q.seq=0;
        q.put({Start,++q.phase});
    }
    void receive(size_t i,TransactionTrace& t) override {
        auto& q=lanes[i];
        auto m=q.get();
        q.received=Clock::now();
        check((m.kind==Scan || m.kind==Insert) && m.seq==q.seq+1 && m.id>q.last_id &&
              m.extra==q.phase,"request sequence or phase");
        q.seq=m.seq;t.txn_id=q.last_id=m.id;
        t.scan_count=0;t.insert_anchor=m.anchor;
        t.operations.assign(1,Operation{m.kind==Scan?OperationKind::RangeRead:OperationKind::Insert,
                                       m.key,m.end,m.value});
    }
    void reply(size_t i,bool committed,bool stop) override {
        auto& q=lanes[i];
        q.service+=nanos(q.received);q.commits+=committed;
        q.put({stop?Stop:Result,q.seq,q.last_id,committed});
        if(!stop)return;
        auto ack=q.get();
        check(ack.kind==Summary && ack.seq==q.seq && ack.id==q.commits && ack.extra==q.phase,
              "phase accounting mismatch");
        std::lock_guard<std::mutex> guard(output);
        std::fprintf(stderr,"verbs_rpc %zu %lu %lu %lu %lu %lu %lu %lu\n",
                     i,q.phase,q.seq,q.commits,q.service,ack.key,ack.end,ack.value);
    }
};
} // namespace

std::unique_ptr<RemoteRequests> serve(const WorkloadConfig& c,bool warm,bool wide,const char* host) {
    return std::make_unique<Server>(c,warm,wide,host);
}

int client(int fd) {
    timeout(fd);
    Config h{};
    control(fd,h,false);
    check(h.magic==Config{}.magic && h.threads>=1 && h.threads<=64 &&
          (h.keys==2097152 || h.keys==100000) && h.txns==10000 && h.seed==8 &&
          h.legacy<=1 && h.range==100 && h.wide<=1 && (h.phases==1 || h.phases==2) &&
          h.theta>=0 && h.theta<=1.5,"unexpected benchmark configuration");
    setenv("RRL_YCSBE_SCAN_1_64",h.wide?"1":"0",1);
    WorkloadConfig c;
    c.kind=WorkloadKind::YcsbE;c.threads=h.threads;c.key_count=h.keys;
    c.transaction_count=h.txns;c.seed=h.seed;c.range_length=h.range;c.zipf_theta=h.theta;
    c.request_distribution="zipfian";c.insert_placement=h.legacy?InsertPlacement::HotUniqueLegacy:InsertPlacement::HotUnique;
    OfficialYcsbEStream stream(c,h.threads,false,true);
    Session session;
    session.setup(fd,h.threads);
    std::atomic<size_t> ready{0};
    std::vector<std::thread> workers;
    for(size_t i=0;i<h.threads;++i)workers.emplace_back([&,i]{
        auto& q=session.lanes[i];
        TransactionTrace t;
        ++ready;
        for(U phase=1;phase<=h.phases;++phase) {
            auto start=q.get();
            check(start.kind==Start && start.seq==phase,"phase start");
            U seq=0,commits=0,rtt=0,generation=0,feedback=0;
            for(;;) {
                auto before=Clock::now();
                check(stream.next(i,t,Clock::time_point::max()),"request generation");
                auto& op=t.operations.at(0);
                generation+=nanos(before);
                before=Clock::now();
                q.put({op.kind==OperationKind::Insert?Insert:Scan,++seq,t.txn_id,
                       op.key,op.end_key,op.value,phase,t.insert_anchor});
                auto result=q.get();
                rtt+=nanos(before);
                check((result.kind==Result || result.kind==Stop) && result.seq==seq &&
                      result.id==t.txn_id && result.key<=1,"reply sequence");
                before=Clock::now();
                stream.complete(i,t,result.key!=0);
                feedback+=nanos(before);
                commits+=result.key;
                if(result.kind==Stop)break;
            }
            q.put({Summary,seq,commits,rtt,generation,feedback,phase});
        }
    });
    while(ready.load()!=h.threads)std::this_thread::yield();
    control(fd,h.magic,true);close(fd);
    for(auto& worker:workers)worker.join();
    std::fprintf(stderr,"verbs_client complete threads=%lu phases=%lu keys=%lu theta=%g wide=%lu\n",
                 h.threads,h.phases,h.keys,h.theta,h.wide);
    return 0;
}
} // namespace rrl::rpc
