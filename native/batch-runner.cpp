// Batch-granularity benchmark for TaskScheduler::submitBatch.
//
// Compares frequent small batches against large-batch bursts under the same
// graph/worker/workload. Every producer owns disjoint contiguous batch ranges
// and retries a whole batch (never individual items) on backpressure /
// dependencyPending until it is accepted or the run deadline expires.
//
// Output is one JSON object on stdout; exit code is nonzero unless every
// completed task matches the serial topological reference and accounting is
// closed. Measurements are fresh-process-per-sample driven by native/run.py.
#include "scheduler.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <numeric>
#include <sys/resource.h>
#include <thread>

using Clock=std::chrono::steady_clock;
double cpuSeconds(const rusage& u){return u.ru_utime.tv_sec+u.ru_utime.tv_usec*1e-6+u.ru_stime.tv_sec+u.ru_stime.tv_usec*1e-6;}
unsigned long long parse(const char* arg){
 std::string text(arg);
 if(text.empty()||text.find_first_not_of("0123456789")!=std::string::npos)throw std::invalid_argument("decimal parameters only");
 return std::stoull(text);
}
struct LatStats {size_t count=0;double medianUs=0,p99Us=0,p999Us=0,maxUs=0,meanUs=0;};
LatStats latencyStats(std::vector<uint64_t> samplesNs){
 LatStats out;out.count=samplesNs.size();
 if(samplesNs.empty())return out;
 std::sort(samplesNs.begin(),samplesNs.end());
 uint64_t sum=0;for(uint64_t x:samplesNs)sum+=x;
 out.meanUs=double(sum)/double(samplesNs.size())/1000.0;
 out.medianUs=samplesNs[samplesNs.size()/2]/1000.0;
 out.p99Us=samplesNs[std::min(samplesNs.size()-1,samplesNs.size()*99/100)]/1000.0;
 out.p999Us=samplesNs[std::min(samplesNs.size()-1,samplesNs.size()*999/1000)]/1000.0;
 out.maxUs=samplesNs.back()/1000.0;
 return out;
}
void printLat(const char* name,const LatStats& s){
 std::cout<<'"'<<name<<"\":{\"count\":"<<s.count<<",\"medianUs\":"<<s.medianUs
  <<",\"p99Us\":"<<s.p99Us<<",\"p999Us\":"<<s.p999Us<<",\"maxUs\":"<<s.maxUs
  <<",\"meanUs\":"<<s.meanUs<<"}";
}
int main(int argc,char**argv){try{
 if(argc!=11&&argc!=12)throw std::invalid_argument("usage: batch-runner SHAPE TASKS WORKERS CAPACITY PRODUCERS BATCH_SIZE SHORT_WORK LONG_WORK CANCEL_MOD SEED [REGIME]");
 std::string shape=argv[1];auto rawN=parse(argv[2]),rawWorkers=parse(argv[3]),rawCapacity=parse(argv[4]),rawProducers=parse(argv[5]);
 auto rawBatch=parse(argv[6]),rawShort=parse(argv[7]),rawLong=parse(argv[8]),rawCancel=parse(argv[9]),rawSeed=parse(argv[10]);
 std::string regime=argc==12?argv[11]:"custom";
 if((shape!="independent"&&shape!="tree"&&shape!="layered")||rawN<1||rawN>100000||rawWorkers<1||rawWorkers>32
  ||rawCapacity<1||rawCapacity>1000000||rawProducers<1||rawProducers>32||rawBatch<1||rawBatch>rawN
  ||rawShort>10000||rawLong>10000||rawCancel>100000||rawSeed>1000000)throw std::invalid_argument("input outside bounded workload");
 int n=int(rawN),workerCount=int(rawWorkers),capacity=int(rawCapacity),producerCount=int(rawProducers),batchSize=int(rawBatch);
 unsigned shortWork=unsigned(rawShort),longWork=unsigned(rawLong),cancelMod=int(rawCancel),seed=unsigned(rawSeed);
 if(shape=="layered"&&n%32)throw std::invalid_argument("layered task count must be multiple of 32");
 const int batchCount=(n+batchSize-1)/batchSize;
 std::vector<TaskSpec> specs(n);
 for(int i=0;i<n;++i){
  specs[i].work=((i+seed)%8==0)?longWork:shortWork;
  if(shape=="tree"&&i)specs[i].parents.push_back((i-1)/2);
  if(shape=="layered"&&i>=32){specs[i].parents.push_back(i-32);specs[i].parents.push_back((i/32-1)*32+(i+1)%32);}
 }
 std::vector<uint64_t> reference(n);
 for(int i=0;i<n;++i){uint64_t input=i;for(int parent:specs[i].parents)input^=reference[parent];reference[i]=taskPayload(input,specs[i].work);}
 TaskScheduler scheduler(specs,workerCount,capacity);
 for(int i=0;i<n;++i)if(cancelMod&&i%cancelMod==cancelMod-1)scheduler.cancel(i);
 struct rusage before{},after{};getrusage(RUSAGE_SELF,&before);
 auto start=Clock::now();scheduler.start();
 std::atomic<bool> timedOut{false};
 std::vector<std::thread> producers;
 // Per-producer samples/counters are merged after join; disjoint batch ownership
 // means no shared mutation except the scheduler's own mutex.
 std::vector<std::vector<uint64_t>> callLatency(producerCount),criticalLatency(producerCount),perTaskLatency(producerCount);
 std::vector<uint64_t> statCalls(producerCount,0),statAccepted(producerCount,0);
 std::vector<uint64_t> statBackpressure(producerCount,0),statDependency(producerCount,0);
 std::vector<uint64_t> statTerminal(producerCount,0),statClosed(producerCount,0);
 auto deadline=start+std::chrono::seconds(30);
 for(int p=0;p<producerCount;++p)producers.emplace_back([&,p]{
  std::vector<int> batch;batch.reserve(size_t(batchSize));
  for(int k=p;k<batchCount;k+=producerCount){
   int lo=k*batchSize,hi=std::min(n,lo+batchSize);
   batch.resize(size_t(hi-lo));
   for(int j=lo;j<hi;++j)batch[j-lo]=j;
   int members=hi-lo;
   for(;;){
    auto t0=Clock::now();
    BatchResult br=scheduler.submitBatch(batch);
    auto t1=Clock::now();
    uint64_t callNs=std::chrono::duration_cast<std::chrono::nanoseconds>(t1-t0).count();
    ++statCalls[p];
    if(br.status==BatchStatus::accepted){
     ++statAccepted[p];
     callLatency[p].push_back(callNs);
     criticalLatency[p].push_back(uint64_t(br.admissionNs));
     perTaskLatency[p].push_back(callNs/uint64_t(members));
     break;
    }
    if(br.status==BatchStatus::backpressure)++statBackpressure[p];
    else if(br.status==BatchStatus::dependencyPending)++statDependency[p];
    else if(br.status==BatchStatus::closed)++statClosed[p];
    else ++statTerminal[p]; // conflict / dependencyCancelled (pre-cancelled subgraph)
    if(Clock::now()>deadline){timedOut=true;return;}
    std::this_thread::yield();
   }
   if(timedOut.load())return;
  }
 });
 for(auto& t:producers)t.join();
 auto submitEnd=Clock::now();
 scheduler.close();scheduler.join();
 auto end=Clock::now();getrusage(RUSAGE_SELF,&after);
 double wall=std::chrono::duration<double>(end-start).count();
 double submitPhase=std::chrono::duration<double>(submitEnd-start).count();
 double drainPhase=std::chrono::duration<double>(end-submitEnd).count();
 auto results=scheduler.results();
 int completed=0,cancelled=0,rejected=0,mismatches=0;
 std::vector<uint64_t> waits;waits.reserve(n);uint64_t checksum=0,expected=0;
 for(int i=0;i<n;++i){
  auto& r=results[i];
  if(r.state==TaskState::completed){++completed;checksum+=r.value;expected+=reference[i];waits.push_back(r.readyToClaimNs);if(r.value!=reference[i])++mismatches;}
  else if(r.state==TaskState::cancelled)++cancelled;
  else if(r.state==TaskState::rejected)++rejected;
  else ++mismatches;
 }
 std::sort(waits.begin(),waits.end());
 double p99=waits.empty()?0:waits[std::min(waits.size()-1,waits.size()*99/100)]/1000.0;
 std::vector<uint64_t> allCall,allCritical,allPerTask;
 uint64_t calls=0,accepted=0,bp=0,dep=0,term=0,closedCalls=0;
 for(int p=0;p<producerCount;++p){
  allCall.insert(allCall.end(),callLatency[p].begin(),callLatency[p].end());
  allCritical.insert(allCritical.end(),criticalLatency[p].begin(),criticalLatency[p].end());
  allPerTask.insert(allPerTask.end(),perTaskLatency[p].begin(),perTaskLatency[p].end());
  calls+=statCalls[p];accepted+=statAccepted[p];bp+=statBackpressure[p];dep+=statDependency[p];term+=statTerminal[p];closedCalls+=statClosed[p];
 }
 LatStats callStats=latencyStats(std::move(allCall));
 LatStats criticalStats=latencyStats(std::move(allCritical));
 LatStats perTaskStats=latencyStats(std::move(allPerTask));
 #ifdef __APPLE__
 long rss=after.ru_maxrss;
 #else
 long rss=after.ru_maxrss*1024; // Linux ru_maxrss is KiB
 #endif
 bool exact=!timedOut&&closedCalls==0&&completed+cancelled+rejected==n&&mismatches==0&&checksum==expected
  &&accepted==uint64_t(batchCount)&&callStats.count==size_t(batchCount);
 std::cout<<"{\"kind\":\"batch\",\"regime\":\""<<regime<<"\",\"shape\":\""<<shape<<"\",\"tasks\":"<<n
  <<",\"workers\":"<<workerCount<<",\"capacity\":"<<capacity<<",\"producers\":"<<producerCount
  <<",\"batchSize\":"<<batchSize<<",\"batchCount\":"<<batchCount<<",\"shortWork\":"<<shortWork
  <<",\"longWork\":"<<longWork<<",\"cancelMod\":"<<cancelMod<<",\"seed\":"<<seed
  <<",\"wallSeconds\":"<<wall<<",\"submitPhaseSeconds\":"<<submitPhase<<",\"drainPhaseSeconds\":"<<drainPhase
  <<",\"cpuSeconds\":"<<(cpuSeconds(after)-cpuSeconds(before))
  <<",\"tasksPerSecond\":"<<(completed/wall)<<",\"p99ReadyToClaimUs\":"<<p99
  <<",\"peakRssBytes\":"<<rss<<",\"completed\":"<<completed<<",\"cancelled\":"<<cancelled
  <<",\"rejected\":"<<rejected<<",\"mismatches\":"<<mismatches<<",\"steals\":"<<scheduler.stealCount()
  <<",\"batchCalls\":"<<calls<<",\"acceptedBatches\":"<<accepted<<",\"retryCalls\":"<<(calls-accepted)
  <<",\"backpressureCalls\":"<<bp<<",\"dependencyPendingCalls\":"<<dep<<",\"terminalBatchCalls\":"<<term
  <<",\"closedCalls\":"<<closedCalls
  <<",\"checksum\":\""<<checksum<<"\",\"expectedChecksum\":\""<<expected<<"\",\"exactOnce\":"<<(exact?"true":"false")
  <<",\"batchInvariant\":\"atomic-all-or-nothing\"";
 std::cout<<",";printLat("batchCallLatencyUs",callStats);
 std::cout<<",";printLat("batchAdmitCriticalUs",criticalStats);
 std::cout<<",";printLat("batchPerTaskLatencyUs",perTaskStats);
 std::cout<<",\"completedByWorker\":[";
 auto counts=scheduler.workerCounts();for(size_t i=0;i<counts.size();++i)std::cout<<(i?",":"")<<counts[i];
 std::cout<<"]}\n";
 return exact?0:1;
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
