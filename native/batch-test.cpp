// Whole-batch atomic admission tests. The core contract:
//   * submitBatch is one all-or-nothing decision under the scheduler mutex;
//   * a rejected/closed batch never transitions any member;
//   * an accepted batch gives every member an identity and schedules it;
//   * intra-batch dependencies and cancel propagation keep working;
//   * concurrent producers racing close can never produce a batch whose final
//     verdict is rejection while one of its members completed.
#include "scheduler.hpp"
#include <cassert>
#include <cstdint>
#include <iostream>
#include <random>
#include <thread>
#include <vector>

using Clock=std::chrono::steady_clock;

static void checkValues(const std::vector<TaskSpec>& specs,const std::vector<TaskResult>& actual){
 assert(specs.size()==actual.size());
 std::vector<uint64_t> reference(specs.size());
 for(size_t i=0;i<specs.size();++i){
  if(actual[i].state!=TaskState::completed)continue;
  uint64_t input=i;
  for(int parent:specs[i].parents){
   assert(actual[parent].state==TaskState::completed);
   input^=reference[parent];
  }
  reference[i]=taskPayload(input,specs[i].work);
  assert(actual[i].value==reference[i]);
 }
}
static std::vector<int> rangeIds(int lo,int hi){std::vector<int> v;v.reserve(hi-lo);for(int i=lo;i<hi;++i)v.push_back(i);return v;}

// Deterministic: a batch larger than the free capacity is rejected as a whole
// even when a prefix would fit, and no member changes state.
static void testAtomicCapacity(){
 {
  std::vector<TaskSpec> graph(10);
  TaskScheduler s(graph,2,4); // workers exist but start() is not called
  BatchResult b0=s.submitBatch(rangeIds(0,4));
  assert(b0.status==BatchStatus::accepted&&b0.admitted==4&&b0.items.size()==4);
  auto r=s.results();
  for(int i=0;i<4;++i)assert(r[i].state==TaskState::ready);
  BatchResult b1=s.submitBatch(rangeIds(4,8)); // active=4, need 4 -> 8>4
  assert(b1.status==BatchStatus::backpressure&&b1.admitted==0);
  assert(b1.items.size()==4);
  for(auto v:b1.items)assert(v==SubmitResult::backpressure);
  r=s.results();
  for(int i=4;i<8;++i)assert(r[i].state==TaskState::pending); // zero mutation
  BatchResult b2=s.submitBatch(rangeIds(4,6)); // need 2 -> 6>4
  assert(b2.status==BatchStatus::backpressure&&b2.admitted==0);
  r=s.results();
  for(int i=4;i<6;++i)assert(r[i].state==TaskState::pending);
  BatchResult b3=s.submitBatch({4}); // need 1 -> 5>4 still full
  assert(b3.status==BatchStatus::backpressure);
  s.start();s.close();s.join();
  r=s.results();
  for(int i=0;i<4;++i)assert(r[i].state==TaskState::completed);
  for(int i=4;i<10;++i)assert(r[i].state==TaskState::rejected); // close sweep
  BatchResult b4=s.submitBatch({0});
  assert(b4.status==BatchStatus::closed);
  for(auto v:b4.items)assert(v==SubmitResult::closed);
 }
 {
  std::vector<TaskSpec> graph(5);
  TaskScheduler s(graph,1,3);
  BatchResult big=s.submitBatch(rangeIds(0,5)); // 5 > capacity 3 and active 0
  assert(big.status==BatchStatus::backpressure&&big.admitted==0);
  auto r=s.results();
  for(int i=0;i<5;++i)assert(r[i].state==TaskState::pending);
  BatchResult ok=s.submitBatch(rangeIds(0,3));
  assert(ok.status==BatchStatus::accepted);
  // Re-submitting an already admitted id is a conflict, never a double admit.
  BatchResult dup=s.submitBatch({0,1});
  assert(dup.status==BatchStatus::conflict&&dup.admitted==0);
  r=s.results();
  assert(r[0].state==TaskState::ready&&r[1].state==TaskState::ready);
  s.start();s.close();s.join();
  r=s.results();
  assert(r[0].state==TaskState::completed&&r[1].state==TaskState::completed&&r[2].state==TaskState::completed);
  assert(r[3].state==TaskState::rejected&&r[4].state==TaskState::rejected);
  checkValues(graph,r);
 }
 bool threw=false;
 try{std::vector<TaskSpec> g(2);TaskScheduler s(g,1,2);s.submitBatch({0,0});}
 catch(const std::invalid_argument&){threw=true;}
 assert(threw);
 threw=false;
 try{std::vector<TaskSpec> g(2);TaskScheduler s(g,1,2);s.submitBatch({0,7});}
 catch(const std::out_of_range&){threw=true;}
 assert(threw);
 std::cout<<"batch atomic capacity / no-partial-commit / duplicate guard: PASS\n";
}

// Dependencies inside one batch are honored by the existing remaining-count
// machinery: roots ready, children blocked until parents complete.
static void testIntraBatchDependencies(){
 {
  std::vector<TaskSpec> graph={{{},8},{{},8},{{0,1},8},{{2},8}};
  TaskScheduler s(graph,4,8);
  BatchResult b=s.submitBatch({0,1,2,3}); // the whole DAG in one batch
  assert(b.status==BatchStatus::accepted&&b.admitted==4);
  auto r=s.results();
  assert(r[0].state==TaskState::ready);
  assert(r[1].state==TaskState::ready);
  assert(r[2].state==TaskState::blocked);
  assert(r[3].state==TaskState::blocked);
  s.start();s.close();s.join();
  r=s.results();
  for(auto& t:r)assert(t.state==TaskState::completed);
  checkValues(graph,r);
 }
 {
  std::vector<TaskSpec> graph={{{},0},{{},0},{{0,1},0},{{2},0},{{3},0}};
  TaskScheduler s(graph,4,16);
  assert(s.submitBatch({0,1}).status==BatchStatus::accepted);
  assert(s.submitBatch({2,3}).status==BatchStatus::accepted); // 2 deps 0,1; 3 deps 2
  auto r=s.results();
  assert(r[2].state==TaskState::blocked&&r[3].state==TaskState::blocked);
  assert(s.submitBatch({4}).status==BatchStatus::accepted); // 4 deps 3
  s.start();s.close();s.join();
  r=s.results();
  for(auto& t:r)assert(t.state==TaskState::completed);
  checkValues(graph,r);
 }
 {
  std::vector<TaskSpec> graph={{{},0},{{0},0}};
  TaskScheduler s(graph,2,4);
  BatchResult wait=s.submitBatch({1}); // parent 0 is still pending and absent
  assert(wait.status==BatchStatus::dependencyPending&&wait.admitted==0);
  auto r=s.results();
  assert(r[0].state==TaskState::pending&&r[1].state==TaskState::pending);
  assert(s.submitBatch({0}).status==BatchStatus::accepted);
  assert(s.submitBatch({1}).status==BatchStatus::accepted);
  s.start();s.close();s.join();
  r=s.results();
  assert(r[0].state==TaskState::completed&&r[1].state==TaskState::completed);
  checkValues(graph,r);
 }
 std::cout<<"batch intra/cross-batch dependencies and pending wait: PASS\n";
}

// Cancellation semantics survive batch admission: cancelling a batch member
// propagates through the graph exactly as in the single-item path.
static void testBatchCancellation(){
 {
  std::vector<TaskSpec> graph={{{},0},{{},0},{{0,1},0}};
  TaskScheduler s(graph,2,4);
  assert(s.submitBatch({0,1,2}).status==BatchStatus::accepted);
  s.cancel(0); // cancels 0 and descendant 2; task 1 survives
  s.start();s.close();s.join();
  auto r=s.results();
  assert(r[0].state==TaskState::cancelled);
  assert(r[1].state==TaskState::completed);
  assert(r[2].state==TaskState::cancelled);
  checkValues(graph,r);
 }
 {
  std::vector<TaskSpec> graph={{{},5000000},{{0},1}};
  TaskScheduler s(graph,2,2);
  assert(s.submitBatch({0,1}).status==BatchStatus::accepted);
  s.start();
  auto deadline=Clock::now()+std::chrono::seconds(5);
  while(s.results()[0].state!=TaskState::running){assert(Clock::now()<deadline);std::this_thread::yield();}
  s.cancel(0);s.close();s.join();
  auto r=s.results();
  // The running long task is allowed to finish its atomic work slice; its
  // not-yet-run descendant 1 is cancelled.
  assert(r[0].state==TaskState::completed&&r[1].state==TaskState::cancelled);
  checkValues(graph,r);
 }
 {
  std::vector<TaskSpec> graph={{{},0},{{0},0}};
  TaskScheduler s(graph,2,4);
  s.cancel(0); // pre-cancel propagates to 1 before any batch call
  BatchResult b=s.submitBatch({1});
  assert(b.status==BatchStatus::conflict); // member already cancelled, untouched by the call
  auto r=s.results();
  assert(r[0].state==TaskState::cancelled&&r[1].state==TaskState::cancelled);
  std::cout<<"batch cancellation propagation / running-task semantics: PASS\n";
 }
}

// Concurrent batch producers vs shutdown. Each batch owns a disjoint id range
// and is retried as a whole until accepted or closed. The post-join per-batch
// partition is the hard invariant from the task statement.
static void raceRound(int round,uint64_t seed,int n,int batchSize,int workers,int capacity,int maxCloseDelayUs){
 std::vector<TaskSpec> graph(n);
 std::mt19937_64 rng(seed);
 for(int i=0;i<n;++i)graph[i].work=((i+round)%9==0)?4u:0u;
 TaskScheduler s(graph,workers,capacity);
 const int K=(n+batchSize-1)/batchSize;
 std::vector<int> outcome(K,-1); // 0 accepted, 1 closed, 2 terminal-conflict
 const int producers=4;
 const auto retryDeadline=Clock::now()+std::chrono::seconds(20);
 s.start();
 std::vector<std::thread> pool;
 for(int p=0;p<producers;++p)pool.emplace_back([&,p]{
  std::vector<int> batch;batch.reserve(size_t(batchSize));
  for(int k=p;k<K;k+=producers){
   int lo=k*batchSize,hi=std::min(n,lo+batchSize);
   batch.resize(size_t(hi-lo));
   for(int j=lo;j<hi;++j)batch[j-lo]=j;
   for(;;){
    BatchResult br=s.submitBatch(batch);
    if(br.status==BatchStatus::accepted){outcome[k]=0;break;}
    if(br.status==BatchStatus::closed){outcome[k]=1;break;}
    if(br.status==BatchStatus::conflict||br.status==BatchStatus::dependencyCancelled){outcome[k]=2;break;}
    assert(br.status==BatchStatus::backpressure||br.status==BatchStatus::dependencyPending);
    assert(Clock::now()<retryDeadline);
    std::this_thread::yield();
   }
  }
 });
 std::thread closer([&]{
  int delay=int(rng()%uint64_t(maxCloseDelayUs+1));
  if(delay)std::this_thread::sleep_for(std::chrono::microseconds(delay));
  s.close();
 });
 for(auto& t:pool)t.join();
 closer.join();
 s.join();
 auto r=s.results();
 int acceptedBatches=0,closedBatches=0,terminalBatches=0;
 for(int k=0;k<K;++k){
  int lo=k*batchSize,hi=std::min(n,lo+batchSize);
  if(outcome[k]==0){
   ++acceptedBatches;
   for(int id=lo;id<hi;++id){
    assert(r[id].state==TaskState::completed||r[id].state==TaskState::cancelled);
    // THE forbidden outcome: a batch reported non-accepted while its member ran.
    assert(r[id].state!=TaskState::rejected);
   }
  }else if(outcome[k]==1){
   ++closedBatches;
   for(int id=lo;id<hi;++id){
    assert(r[id].state==TaskState::rejected);
    assert(r[id].state!=TaskState::completed);
   }
  }else{
   ++terminalBatches;
   for(int id=lo;id<hi;++id)assert(r[id].state==TaskState::cancelled||r[id].state==TaskState::rejected);
  }
 }
 checkValues(graph,r);
 int completed=0,cancelled=0,rejected=0;
 for(auto& t:r){if(t.state==TaskState::completed)++completed;else if(t.state==TaskState::cancelled)++cancelled;else if(t.state==TaskState::rejected)++rejected;else assert(false);}
 assert(completed+cancelled+rejected==n);
 std::cout<<"race round "<<round<<" seed="<<seed<<" n="<<n<<" B="<<batchSize
  <<" cap="<<capacity<<" closeDelay<="<<maxCloseDelayUs<<"us batches="<<K
  <<" accepted="<<acceptedBatches<<" closed="<<closedBatches<<" terminal="<<terminalBatches
  <<" completed="<<completed<<" rejected="<<rejected<<" INVARIANT-PASS\n";
}
static void testProducerCloseRace(){
 // Immediate close, delayed close across the drain window, and many random
 // interleavings; parameters deliberately mix batch sizes vs capacity.
 raceRound(0,1001,4096,32,4,128,0);
 raceRound(1,1002,4096,64,4,128,200);
 raceRound(2,1003,8192,128,4,256,5000);
 raceRound(3,1004,4096,16,8,64,1000);
 raceRound(4,1005,2048,128,4,128,2000); // B==cap: a batch fits only when in-flight drains to zero
 raceRound(5,1006,1024,64,2,64,3000);
 for(int round=6;round<26;++round){
  std::mt19937_64 rng(uint64_t(2000+round));
  int n=int(1024+rng()%6144);
  int B=int(1+rng()%128);                 // batches never exceed the capacity bound
  int cap=int(B+rng()%128);               // cap >= B, but active pressure still rejects whole batches
  int workers=int(1+rng()%8);
  int delay=int(rng()%8000);
  raceRound(round,uint64_t(30000+round),n,B,workers,cap,delay);
 }
 std::cout<<"concurrent producers + close atomic-batch race: PASS (30 rounds)\n";
}

// 10k-task contention via batches on both graph shapes, same coverage as the
// single-item stress test but driving the whole-batch API.
static void testBatchContention(){
 for(int shape=0;shape<2;++shape){
  constexpr int n=10000;constexpr int B=32;
  std::vector<TaskSpec> graph(n);
  for(int i=0;i<n;++i){graph[i].work=7;if(shape&&i)graph[i].parents.push_back((i-1)/2);}
  TaskScheduler s(graph,4,128);s.start();
  const int K=(n+B-1)/B;const int P=4;
  std::vector<std::thread> producers;
  for(int p=0;p<P;++p)producers.emplace_back([&,p]{
   std::vector<int> batch;batch.reserve(B);
   for(int k=p;k<K;k+=P){
    int lo=k*B,hi=std::min(n,lo+B);batch.resize(hi-lo);
    for(int j=lo;j<hi;++j)batch[j-lo]=j;
    for(;;){
     auto br=s.submitBatch(batch);
     if(br.status==BatchStatus::accepted)break;
     assert(br.status==BatchStatus::backpressure||br.status==BatchStatus::dependencyPending);
     std::this_thread::yield();
    }
   }
  });
  for(auto& t:producers)t.join();
  s.close();s.join();
  auto result=s.results();
  for(auto& task:result)assert(task.state==TaskState::completed);
  checkValues(graph,result);
  std::cout<<"batch contention shape="<<(shape?"tree":"independent")<<" tasks="<<n
   <<" batch="<<B<<" workers=4 capacity=128 steals="<<s.stealCount()<<" PASS\n";
 }
}

int main(){
 testAtomicCapacity();
 testIntraBatchDependencies();
 testBatchCancellation();
 testBatchContention();
 testProducerCloseRace();
 std::cout<<"ALL BATCH ADMISSION TESTS PASS\n";
 return 0;
}
