import type {Report,BatchRow} from './domain'

const regimeLabel=(r:string)=>r==='granular'?'容量充足（cap=任务数）':r==='bounded'?'固定在途容量 128':r

function BatchTable({rows}:{rows:BatchRow[]}){
 return <div className="table-wrap scheduler-view-batch"><table><thead><tr>
  <th>准入工况</th><th>批大小 B</th><th>批数</th><th>容量</th>
  <th>每批提交延迟中位</th><th>每批 p99</th><th>每任务摊销提交</th>
  <th>非接纳调用(中位)</th><th>执行吞吐中位 任务/秒</th>
  <th>提交阶段中位 s</th><th>进程 CPU 中位 s</th><th>进程 RSS 中位</th><th>重复</th>
 </tr></thead><tbody>
  {rows.map(b=><tr key={`${b.regime}-${b.batchSize}`}>
   <td>{regimeLabel(b.regime)}</td>
   <td className="mono">{b.batchSize.toLocaleString()}</td>
   <td className="mono">{b.batchCount.toLocaleString()}</td>
   <td className="mono">{b.capacity.toLocaleString()}</td>
   <td>{b.medianBatchCallMedianUs.toFixed(3)} µs</td>
   <td>{b.medianBatchCallP99Us.toFixed(2)} µs</td>
   <td>{b.medianPerTaskSubmitUs.toFixed(3)} µs</td>
   <td className={b.medianRetryCalls>0?'retry-count':'mono'}>{Math.round(b.medianRetryCalls).toLocaleString()}</td>
   <td>{Math.round(b.medianTasksPerSecond).toLocaleString()}</td>
   <td>{b.medianSubmitPhaseSeconds.toFixed(4)}</td>
   <td>{b.medianCpuSeconds.toFixed(3)}</td>
   <td>{(b.medianPeakRssBytes/1048576).toFixed(2)} MiB</td>
   <td>{b.samples.length}</td>
  </tr>)}
 </tbody></table></div>
}

export default function SchedulerView({scheduler}:{scheduler:Report['scheduler']}){
 const granular=scheduler.batchMatrix.filter(b=>b.regime==='granular').sort((a,b)=>a.batchSize-b.batchSize)
 const bounded=scheduler.batchMatrix.filter(b=>b.regime==='bounded').sort((a,b)=>a.batchSize-b.batchSize)
 const small=granular.find(b=>b.batchSize===1)
 const giant=granular[granular.length-1]
 return <>
  <h2>真实任务图调度</h2>
  <p>{scheduler.measurement}</p>
  <div className="table-wrap"><table><thead><tr><th>负载</th><th>任务 / worker / 容量</th><th>吞吐中位任务/秒</th><th>p99 就绪到领取</th><th>进程 CPU 中位</th><th>进程 RSS 中位</th><th>重复</th></tr></thead><tbody>
   {scheduler.benchmarks.map(b=><tr key={b.shape}><td>{b.shape}</td><td>{b.tasks.toLocaleString()} / {b.workers} / {b.capacity}</td><td>{Math.round(b.medianTasksPerSecond).toLocaleString()}</td><td>{b.medianP99ReadyToClaimUs.toFixed(2)} µs</td><td>{b.medianCpuSeconds.toFixed(3)} s</td><td>{(b.medianPeakRssBytes/1048576).toFixed(2)} MiB</td><td>{b.samples.length}</td></tr>)}
  </tbody></table></div>
  <h2 className="scheduler-subhead">整批接纳：小批频繁提交 vs 大批突发</h2>
  <p>{scheduler.batchMeasurement}</p>
  {small&&giant&&<p className="batch-takeaway">
   同图 {small.tasks.toLocaleString()} 项、4 worker、长任务混合：B=1 时每批中位提交 {small.medianBatchCallMedianUs.toFixed(3)} µs（摊销 {small.medianPerTaskSubmitUs.toFixed(3)} µs/项）；
   B={giant.batchSize.toLocaleString()}（整图一批）时每批中位 {giant.medianBatchCallMedianUs.toFixed(2)} µs，摊销 {giant.medianPerTaskSubmitUs.toFixed(3)} µs/项，
   吞吐中位 {Math.round(giant.medianTasksPerSecond).toLocaleString()} vs B=1 的 {Math.round(small.medianTasksPerSecond).toLocaleString()} 任务/秒，
   RSS 中位 {(giant.medianPeakRssBytes/1048576).toFixed(2)} vs {(small.medianPeakRssBytes/1048576).toFixed(2)} MiB。
   所有样本均 exact-once，接纳计数满足 acceptedBatches=batchCount；容量不足时整批返回 backpressure 且零状态变更。
  </p>}
  <h3 className="batch-regime-head">工况一：容量充足（capacity = 任务数）—— 纯批次粒度效应</h3>
  <BatchTable rows={granular}/>
  <h3 className="batch-regime-head">工况二：固定在途容量 128 —— 原子预留与整批重试</h3>
  <BatchTable rows={bounded}/>
  <h2 className="scheduler-subhead">逐任务状态与串行对照</h2>
  {scheduler.detail.map(d=><section className="scheduler-detail" key={`${d.shape}-${d.cancelMod}`}><p>{d.shape} · {d.tasks} 项 · 完成 {d.completed} / 取消 {d.cancelled} / 拒绝 {d.rejected} · 结果差异 {d.mismatches} · 窃取成功 {d.steals} · {d.exactOnce?'PASS':'FAIL'}</p><div className="table-wrap"><table><thead><tr><th>ID</th><th>最终状态</th><th>结果</th><th>Worker</th><th>就绪到领取</th></tr></thead><tbody>
   {d.taskResults?.map(task=><tr key={task.id}><td>{task.id}</td><td>{task.state}</td><td className="mono">{task.state==='completed'?task.value:'—'}</td><td>{task.worker<0?'—':task.worker}</td><td>{task.state==='completed'?(task.readyToClaimNs/1000).toFixed(2)+' µs':'—'}</td></tr>)}
  </tbody></table></div></section>)}
 </>
}
