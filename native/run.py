#!/usr/bin/env python3
"""Build, stress, export real native results. Each measurement uses a new process."""
import argparse,json,subprocess,platform,datetime,pathlib,statistics,os,shutil
ROOT=pathlib.Path(__file__).resolve().parent.parent
os.chdir(ROOT)
p=argparse.ArgumentParser();p.add_argument('--sanitize',choices=['address','thread']);p.add_argument('--export',default='public/native-results.json');p.add_argument('--quick',action='store_true');args=p.parse_args()
CXX=shutil.which('clang++') or shutil.which('g++')
if not CXX:raise SystemExit('need clang++ or g++ with C++20 support')
# -Wno-misleading-indentation: the compact one-line style in the baseline sources
# triggers that GCC warning under -Werror; clang accepts the same suppression.
warn=['-Wall','-Wextra','-Wno-misleading-indentation']
if args.sanitize:
 flags=['-std=c++20','-O1','-g','-pthread','-fsanitize='+args.sanitize+(',undefined' if args.sanitize=='address' else ''),'-fno-omit-frame-pointer']
else:
 flags=['-std=c++20','-O2','-pthread','-Werror',*warn]
for file in ['test','runner','scheduler-test','scheduler-runner','batch-test','batch-runner']:
 subprocess.run([CXX,*flags,'native/'+file+'.cpp','-o','native/'+file],check=True)
subprocess.run(['python3','native/test-cli.py','native/runner'],check=True)
subprocess.run(['native/test'],check=True)
subprocess.run(['native/scheduler-test'],check=True)
subprocess.run(['native/batch-test'],check=True)
def call(*argv):
 r=subprocess.run(['native/runner',*map(str,argv)],text=True,capture_output=True,timeout=40)
 if r.returncode:raise RuntimeError(r.stdout+r.stderr)
 return json.loads(r.stdout)
aba=call('aba');stress=[]
for cap in [1,2,64]:
 for thieves in [0,1,4,8]:
  for n in [0,1,10000 if args.quick else 100000]:
   stress.append(call('atomic',n,thieves,cap,0))
rows=[]
for mode,t in [('serial',0),('mutex',1),('atomic',1),('mutex',4),('atomic',4)]:
 for work in [0,64]:
  call(mode,20000,t,1024,work) # discarded warmup process
  samples=[call(mode,100000,t,1024,work) for _ in range(3 if args.quick else 5)]
  rows.append({'mode':mode,'thieves':t,'work':work,'samples':samples,'medianTasksPerSecond':statistics.median(x['tasksPerSecond'] for x in samples)})
def schedule_call(*argv):
 r=subprocess.run(['native/scheduler-runner',*map(str,argv)],text=True,capture_output=True,timeout=40)
 if r.returncode:raise RuntimeError(r.stdout+r.stderr)
 return json.loads(r.stdout)
scheduler_detail=[schedule_call(shape,64,4,8,2,0,64,cancel,1) for shape,cancel in [('layered',0),('tree',17)]]
scheduler_rows=[]
for shape in ['independent','tree','layered']:
 n=4096 if args.quick else 65536
 workload=(shape,n,4,128,4,0,64,0,1)
 schedule_call(*workload)
 samples=[schedule_call(*workload) for _ in range(3 if args.quick else 5)]
 scheduler_rows.append({'shape':shape,'tasks':n,'workers':4,'capacity':128,'producers':4,'shortWork':0,'longWork':64,'seed':1,'samples':samples,
  'medianTasksPerSecond':statistics.median(x['tasksPerSecond'] for x in samples),
  'medianP99ReadyToClaimUs':statistics.median(x['p99ReadyToClaimUs'] for x in samples),
  'medianCpuSeconds':statistics.median(x['cpuSeconds'] for x in samples),
  'medianPeakRssBytes':statistics.median(x['peakRssBytes'] for x in samples)})
def batch_call(*argv):
 r=subprocess.run(['native/batch-runner',*map(str,argv)],text=True,capture_output=True,timeout=60)
 if r.returncode:raise RuntimeError(r.stdout+r.stderr)
 return json.loads(r.stdout)
# Whole-batch admission granularity comparison. Two regimes isolate the two
# relevant constraints:
#  granular: capacity == tasks so any batch (up to the whole graph) reserves
#            atomically without capacity retries; measures batch granularity
#            itself (call latency, amortized per-task cost, throughput, RSS).
#  bounded:  fixed in-flight capacity 128 (the scheduler benchmark baseline)
#            with batch sizes <= 128; whole batches that do not fit are rejected
#            atomically and retried, exposing the admission/backpressure cost.
batch_n=4096 if args.quick else 65536
batch_sample_count=3 if args.quick else 5
batch_plan=[('granular',batch_n,[1,4,64,256,1024,4096] + ([] if args.quick else [batch_n]),batch_n),
            ('bounded',batch_n,[1,4,16,64,128],128)]
batch_rows=[]
for regime,bn,sizes,cap in batch_plan:
 for bsize in sizes:
  workload=('independent',bn,4,cap,4,bsize,0,64,0,1,regime)
  batch_call(*workload) # discarded warmup process
  samples=[batch_call(*workload) for _ in range(batch_sample_count)]
  batch_rows.append({'regime':regime,'shape':'independent','tasks':bn,'workers':4,'capacity':cap,
   'producers':4,'batchSize':bsize,'batchCount':(bn+bsize-1)//bsize,'shortWork':0,'longWork':64,'seed':1,
   'samples':samples,
   'medianTasksPerSecond':statistics.median(x['tasksPerSecond'] for x in samples),
   'medianWallSeconds':statistics.median(x['wallSeconds'] for x in samples),
   'medianSubmitPhaseSeconds':statistics.median(x['submitPhaseSeconds'] for x in samples),
   'medianCpuSeconds':statistics.median(x['cpuSeconds'] for x in samples),
   'medianPeakRssBytes':statistics.median(x['peakRssBytes'] for x in samples),
   'medianBatchCallMedianUs':statistics.median(x['batchCallLatencyUs']['medianUs'] for x in samples),
   'medianBatchCallP99Us':statistics.median(x['batchCallLatencyUs']['p99Us'] for x in samples),
   'medianPerTaskSubmitUs':statistics.median(x['batchPerTaskLatencyUs']['medianUs'] for x in samples),
   'medianRetryCalls':statistics.median(x['retryCalls'] for x in samples),
   'medianBackpressureCalls':statistics.median(x['backpressureCalls'] for x in samples)})
report={'schemaVersion':2,'generatedAt':datetime.datetime.now(datetime.timezone.utc).isoformat(),'environment':{'platform':platform.platform(),'machine':platform.machine(),'logicalCpus':os.cpu_count(),'compiler':subprocess.check_output([CXX,'--version'],text=True).strip().splitlines()[0],'cxx':CXX,'flags':flags},'measurement':'Fresh process per sample; startup excluded; timing includes queue operations, deterministic payload, per-worker completion append and shared completion counter, thread join. RSS is whole process high-water including exact-once verification and reserved result buffers; not queue-only memory. Owner publishes in bursts and helps consume. Warmup process discarded; no CPU pinning.','reclamation':'Fixed atomic ring storage alive until all threads join. Hazard pointers and epoch reclamation are NOT implemented. ABA slot-token fixture is independent of task completion.','aba':aba,'stress':stress,'benchmarks':rows,'scheduler':{'measurement':'Static DAG, bounded accepted in-flight tasks, four concurrent producers, per-worker owner deque and thieves. Queue latency runs from ready to claim. CPU is process user+system delta; RSS is whole-process high water (ru_maxrss converted to bytes on every platform). Each sample checks every completed result against serial topological reference; startup includes worker creation. No CPU pinning.','detail':scheduler_detail,'benchmarks':scheduler_rows,'batchMeasurement':'Atomic whole-batch admission via TaskScheduler::submitBatch: a batch is one mutex-serialized all-or-nothing decision (feasibility scan plus commit); rejection/closed mutates no task state. Each sample is a fresh process; four producers own disjoint contiguous batch ranges and retry whole batches. batchCallLatencyUs is caller-observed wall time of accepted submitBatch calls (includes mutex wait); batchPerTaskLatencyUs amortizes that call over the batch member count. Retry/backpressure counts are non-accepted attempts. RSS includes per-batch latency samples retained for the measurement. native/batch-test covers deterministic atomic capacity, intra-batch dependencies, cancellation and 30 concurrent-producer/close race rounds; run it directly for the invariant log.','batchMatrix':batch_rows}}
pathlib.Path(args.export).parent.mkdir(parents=True,exist_ok=True);pathlib.Path(args.export).write_text(json.dumps(report,indent=2)+'\n')
print(f'PASS {len(stress)} queue stress cases; {len(rows)} queue benchmarks; {len(scheduler_detail)} scheduler detail cases; {len(scheduler_rows)} scheduler benchmarks; {len(batch_rows)} batch granularity rows; export {args.export}')
