#pragma once
#include "queue.hpp"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

struct TaskSpec {
 std::vector<int> parents;
 unsigned work=0;
};
enum class TaskState { pending, blocked, ready, running, completed, cancelled, rejected };
enum class SubmitResult { accepted, backpressure, dependencyPending, terminal, closed };
// Whole-batch admission verdict. A batch is one atomic decision: either every
// id is transitioned into the scheduler (ready/blocked, counted in the fixed
// in-flight capacity) or the call mutates nothing and the caller may retry the
// same logical batch later.
enum class BatchStatus {
 accepted,              // every member got an admission identity and is scheduled
 backpressure,          // active + batch size > capacity; no member admitted
 dependencyPending,     // a parent outside this batch is still unsubmitted
 dependencyCancelled,   // a parent outside this batch was cancelled/rejected
 conflict,              // a member is already admitted/terminal (duplicate use)
 closed                 // scheduler shutdown won the race; nothing was admitted
};
struct BatchResult {
 BatchStatus status=BatchStatus::closed;
 size_t requested=0;    // ids in the call
 size_t admitted=0;     // ids transitioned by this call (== requested iff accepted)
 uint64_t admissionNs=0; // critical-section cost of the decision+commit
 std::vector<SubmitResult> items; // per id, same order as the input ids
};
inline const char* batchStatusName(BatchStatus s){
 switch(s){case BatchStatus::accepted:return "accepted";
 case BatchStatus::backpressure:return "backpressure";
 case BatchStatus::dependencyPending:return "dependencyPending";
 case BatchStatus::dependencyCancelled:return "dependencyCancelled";
 case BatchStatus::conflict:return "conflict";
 case BatchStatus::closed:return "closed";}return "invalid";
}
struct TaskResult {
 TaskState state=TaskState::pending;
 uint64_t value=0;
 uint64_t readyToClaimNs=0;
 int worker=-1;
};
inline const char* stateName(TaskState s){
 switch(s){case TaskState::pending:return "pending";case TaskState::blocked:return "blocked";
 case TaskState::ready:return "ready";case TaskState::running:return "running";
 case TaskState::completed:return "completed";case TaskState::cancelled:return "cancelled";
 case TaskState::rejected:return "rejected";}return "invalid";
}
inline uint64_t taskPayload(uint64_t x,unsigned work){
 for(unsigned i=0;i<work;++i)x=(x^(x>>13))*0x9e3779b97f4a7c15ULL+17;
 return x;
}

class TaskScheduler {
 using Clock=std::chrono::steady_clock;
 struct Entry {TaskResult result;int remaining=0;Clock::time_point readyAt{};};
 const std::vector<TaskSpec> specs;
 const size_t limit;
 std::vector<std::vector<int>> successors;
 std::vector<Entry> entries;
 std::vector<std::unique_ptr<WorkDeque>> local;
 std::vector<std::thread> workers;
 std::vector<size_t> completedByWorker;
 std::deque<int> ingress;
 mutable std::mutex mutex;
 std::condition_variable cv;
 size_t active=0,readyPhysical=0,running=0,steals=0;
 bool started=false,closed=false;
 // Generation markers for the batch currently being decided. All batch calls
 // and state mutations take `mutex`, so one marker vector + token is enough;
 // it lets the atomic check treat parents that are members of the same batch
 // as admitted by this very call instead of seeing their still-pending state.
 std::vector<uint64_t> batchMark;
 uint64_t batchToken=0;

 void cancelTreeLocked(int root){
  std::deque<int> visit{root};
  std::vector<unsigned char> seen(entries.size());
  while(!visit.empty()){
   int id=visit.front();visit.pop_front();
   if(seen[id]++)continue;
   auto& e=entries[id];
   if(e.result.state==TaskState::pending || e.result.state==TaskState::blocked){
    if(e.result.state==TaskState::blocked)--active;
    e.result.state=TaskState::cancelled;
   }else if(e.result.state==TaskState::ready){
    // Physical queue entry remains until a worker drains the tombstone.
    e.result.state=TaskState::cancelled;
   }
   for(int child:successors[id])visit.push_back(child);
  }
 }
 bool takeLocal(size_t worker,int& id,bool& stolen){
  uint64_t value=0;
  if(local[worker]->pop(value)){id=int(value);stolen=false;return true;}
  for(size_t step=1;step<local.size();++step){
   size_t other=(worker+step)%local.size();
   if(local[other]->steal(value)){id=int(value);stolen=true;return true;}
  }
  return false;
 }
 void work(size_t worker){
  for(;;){
   int id=-1;bool stolen=false;
   if(!takeLocal(worker,id,stolen)){
    std::unique_lock lock(mutex);
    if(!ingress.empty()){
     for(int i=0;i<16&&!ingress.empty();++i){
      int next=ingress.front();
      if(!local[worker]->push(uint64_t(next)))break;
      ingress.pop_front();
     }
     lock.unlock();cv.notify_all();continue;
    }
    if(closed&&readyPhysical==0&&running==0)break;
    cv.wait(lock,[&]{return !ingress.empty()||readyPhysical>0||(closed&&running==0);});
    continue;
   }
   bool execute=false;
   {
    std::lock_guard lock(mutex);
    --readyPhysical;
    if(stolen)++steals;
    auto& e=entries[id];
    if(e.result.state==TaskState::ready){
     e.result.state=TaskState::running;
     e.result.worker=int(worker);
     e.result.readyToClaimNs=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-e.readyAt).count();
     ++running;execute=true;
    }else if(e.result.state==TaskState::cancelled){
     --active;
    }else throw std::logic_error("claimed task in invalid state");
   }
   cv.notify_all();
   if(!execute)continue;
   uint64_t input=uint64_t(id);
   for(int parent:specs[id].parents)input^=entries[parent].result.value;
   uint64_t value=taskPayload(input,specs[id].work);
   {
    std::lock_guard lock(mutex);
    auto& e=entries[id];e.result.state=TaskState::completed;e.result.value=value;
    --running;--active;++completedByWorker[worker];
    for(int child:successors[id]){
     auto& c=entries[child];
     if(--c.remaining==0&&c.result.state==TaskState::blocked){
      c.result.state=TaskState::ready;c.readyAt=Clock::now();
      ingress.push_back(child);++readyPhysical;
     }
    }
   }
   cv.notify_all();
  }
 }
public:
 TaskScheduler(std::vector<TaskSpec> input,size_t workerCount,size_t capacity)
  :specs(std::move(input)),limit(capacity),successors(specs.size()),entries(specs.size()),completedByWorker(workerCount),batchMark(specs.size(),0){
  if(!workerCount||!capacity||capacity>1000000)throw std::invalid_argument("workers/capacity");
  for(size_t id=0;id<specs.size();++id){
   auto parents=specs[id].parents;
   std::sort(parents.begin(),parents.end());
   if(std::adjacent_find(parents.begin(),parents.end())!=parents.end())throw std::invalid_argument("duplicate dependency");
   for(int parent:parents){if(parent<0||size_t(parent)>=id)throw std::invalid_argument("dependencies must precede task");successors[parent].push_back(int(id));}
   entries[id].remaining=int(parents.size());
  }
  for(size_t i=0;i<workerCount;++i)local.push_back(std::make_unique<WorkDeque>(capacity));
 }
 ~TaskScheduler(){close();join();}
 TaskScheduler(const TaskScheduler&)=delete;
 TaskScheduler& operator=(const TaskScheduler&)=delete;
 void start(){
  std::lock_guard lock(mutex);if(started)throw std::logic_error("already started");started=true;
  for(size_t i=0;i<local.size();++i)workers.emplace_back([this,i]{work(i);});
 }
 SubmitResult submit(int id){
  std::lock_guard lock(mutex);
  if(closed)return SubmitResult::closed;
  if(id<0||size_t(id)>=specs.size())throw std::out_of_range("task id");
  auto& e=entries[id];if(e.result.state!=TaskState::pending)return SubmitResult::terminal;
  for(int parent:specs[id].parents){
   auto s=entries[parent].result.state;
   if(s==TaskState::pending)return SubmitResult::dependencyPending;
   if(s==TaskState::cancelled||s==TaskState::rejected){cancelTreeLocked(id);return SubmitResult::terminal;}
  }
  if(active>=limit)return SubmitResult::backpressure;
  ++active;
  if(e.remaining==0){e.result.state=TaskState::ready;e.readyAt=Clock::now();ingress.push_back(id);++readyPhysical;cv.notify_all();}
  else e.result.state=TaskState::blocked;
  return SubmitResult::accepted;
 }
 void cancel(int id){
  std::lock_guard lock(mutex);
  if(id<0||size_t(id)>=specs.size())throw std::out_of_range("task id");
  cancelTreeLocked(id);cv.notify_all();
 }
 // Atomic whole-batch admission. The feasibility scan and the commit run in one
 // critical section: concurrent producers and close() serialize on `mutex`, so
 // a batch can never be reported rejected after some of its members were
 // admitted (or completed). A non-accepted result performs no state change.
 BatchResult submitBatch(const std::vector<int>& ids){
  const auto tBegin=Clock::now();
  std::lock_guard lock(mutex);
  BatchResult out;out.requested=ids.size();out.items.resize(ids.size());
  if(closed){
   out.status=BatchStatus::closed;
   std::fill(out.items.begin(),out.items.end(),SubmitResult::closed);
   out.admissionNs=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-tBegin).count();
   return out;
  }
  for(int id:ids)if(id<0||size_t(id)>=specs.size())throw std::out_of_range("task id");
  if(ids.empty()){
   out.status=BatchStatus::accepted;out.admitted=0;
   out.admissionNs=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-tBegin).count();
   return out;
  }
  // New generation: mark every member so in-batch dependency edges resolve.
  uint64_t token=++batchToken;
  for(int id:ids){
   if(batchMark[size_t(id)]==token)throw std::invalid_argument("duplicate id in batch");
   batchMark[size_t(id)]=token;
  }
  auto verdictFor=[&](int id)->SubmitResult{
   const auto& e=entries[size_t(id)];
   if(e.result.state!=TaskState::pending)return SubmitResult::terminal;
   for(int parent:specs[size_t(id)].parents){
    if(batchMark[size_t(parent)]==token)continue; // admitted with this batch
    TaskState ps=entries[size_t(parent)].result.state;
    if(ps==TaskState::pending)return SubmitResult::dependencyPending;
    if(ps==TaskState::cancelled||ps==TaskState::rejected)return SubmitResult::terminal;
   }
   if(active+ids.size()>limit)return SubmitResult::backpressure;
   return SubmitResult::accepted;
  };
  BatchStatus decision=BatchStatus::accepted;
  bool sawBackpressure=false,sawDependencyPending=false,sawTerminal=false,sawCancelledParent=false;
  for(size_t i=0;i<ids.size();++i){
   SubmitResult v=verdictFor(ids[i]);
   out.items[i]=v;
   if(v==SubmitResult::accepted)continue;
   if(v==SubmitResult::backpressure){sawBackpressure=true;continue;}
   if(v==SubmitResult::dependencyPending){sawDependencyPending=true;continue;}
   sawTerminal=true;
   // A terminal verdict is a cancelled/rejected outside parent or a member
   // already past pending; distinguish the dependency-cancelled case when
   // the member itself is still pending.
   if(entries[size_t(ids[i])].result.state==TaskState::pending){
    for(int parent:specs[size_t(ids[i])].parents)
     if(batchMark[size_t(parent)]!=token){
      TaskState ps=entries[size_t(parent)].result.state;
      if(ps==TaskState::cancelled||ps==TaskState::rejected)sawCancelledParent=true;
     }
   }
  }
  // Deterministic primary reason: non-retryable terminal/conflict first, then
  // dependency wait, then capacity. Per-item verdicts retain the full detail.
  if(sawTerminal)decision=sawCancelledParent?BatchStatus::dependencyCancelled:BatchStatus::conflict;
  else if(sawDependencyPending)decision=BatchStatus::dependencyPending;
  else if(sawBackpressure)decision=BatchStatus::backpressure;
  if(decision!=BatchStatus::accepted){
   // Whole-batch rejection: no entry was touched. Markers are generation
   // tagged; a later retry uses a fresh token and never reads stale marks.
   out.status=decision;out.admitted=0;
   out.admissionNs=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-tBegin).count();
   return out;
  }
  // Commit: every member obtains its admission identity together.
  const auto now=Clock::now();
  for(int id:ids){
   auto& e=entries[size_t(id)];
   ++active;
   if(e.remaining==0){
    e.result.state=TaskState::ready;e.readyAt=now;
    ingress.push_back(id);++readyPhysical;
   }else e.result.state=TaskState::blocked;
  }
  out.status=BatchStatus::accepted;out.admitted=ids.size();
  std::fill(out.items.begin(),out.items.end(),SubmitResult::accepted);
  cv.notify_all();
  out.admissionNs=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-tBegin).count();
  return out;
 }
 void close(){
  std::lock_guard lock(mutex);
  if(closed)return;
  closed=true;
  for(size_t i=0;i<entries.size();++i)if(entries[i].result.state==TaskState::pending){
   entries[i].result.state=TaskState::rejected;
   for(int child:successors[i])cancelTreeLocked(child);
  }
  cv.notify_all();
 }
 void join(){close();for(auto& t:workers)if(t.joinable())t.join();}
 std::vector<TaskResult> results()const{
  std::lock_guard lock(mutex);
  std::vector<TaskResult> out;out.reserve(entries.size());
  for(auto& e:entries)out.push_back(e.result);
  return out;
 }
 std::vector<size_t> workerCounts()const{std::lock_guard lock(mutex);return completedByWorker;}
 size_t stealCount()const{std::lock_guard lock(mutex);return steals;}
};
