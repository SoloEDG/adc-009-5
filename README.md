# ADC-009 — 原生工作窃取任务图调度基线

真实 C++20 单 owner / 多 thief 固定容量工作窃取队列、静态任务图执行器、互斥参考和串行结果参考。React 页面只呈现本机原生程序导出的结果，不运行线程模拟。这里是可测的研究基线，不是经过形式证明或生产部署验证的调度库；原生语言本身不证明候选题满足“极限性能”难度。

## 入口

需要 Python 3、支持 C++20 的编译器（`clang++` 优先，缺失时 `native/run.py` 自动回退 `g++`；本仓库已在 Linux arm64 / g++ 12.2 下用同一脚本实测通过）、Node.js 20.19+。基线最初在 macOS ARM64 / Apple Clang 21 实测；Linux 路径现已验证，RSS 在两个平台都按字节换算（Linux `ru_maxrss` 为 KiB）。

```sh
npm ci
npm run check          # 编译、队列/任务图/整批接纳并发测试、压力与基准导出、TS检查、前端测试、生产构建
npm run dev            # 打开 Vite 地址查看 public/native-results.json
npm run native:asan   # AddressSanitizer + UndefinedBehaviorSanitizer
npm run native:tsan   # ThreadSanitizer；环境可能不支持，不能用ASan替代
```

`python3 native/run.py --quick` 为较短验证；完整默认使用每组5次测量、预热后另启进程。一次成功的原生运行才会覆盖导出。失败时可能保留旧导出，页面显示其时间；以命令退出码为准。Sanitizer 使用独立导出，且会替换本地可执行文件；运行正常基准请重新执行 `npm run native`。禁止并行运行这些编译脚本。

单次自定义测量（需先构建）：

```sh
./native/runner atomic 100000 4 1024 64
./native/runner mutex 100000 4 1024 64
./native/runner serial 100000 0 1024 64
./native/runner aba
./native/scheduler-runner layered 64 4 8 2 0 64 0 1
./native/scheduler-runner tree 65536 4 128 4 0 64 0 1
./native/batch-test
./native/batch-runner independent 65536 4 65536 4 4096 0 64 0 1 granular
./native/batch-runner independent 65536 4 128 4 128 0 64 0 1 bounded
```

参数为路径、任务数、thief 数、容量、每任务整数运算轮数。模式之外的参数/能力被拒绝。任务上限1000万、thief上限64、容量上限100万、work上限1万；这些是本地实验保护界限，不是已通过的性能SLO。每次运行有30秒内部超时及40秒脚本超时。

任务图入口参数依次为图形状（independent/tree/layered）、任务数、worker 数、同时准入容量、生产者数、短任务计算轮数、长任务计算轮数、取消周期和确定性种子。`layered` 以 32 项一层，后续任务各依赖上一层两项；任务数须为 32 的倍数。每 8 项按种子位置选择一个长任务。取消周期 0 表示不预取消，17 表示预取消第 17、34 等项及其尚未运行的后代。此入口输出逐任务最终状态、串行参考结果校验、吞吐、就绪到领取 p99、进程 CPU 时间与 RSS；任务数不超过 128 时还输出逐项结果。

整批对比入口 `batch-runner` 在上述 9 个参数后增加 `BATCH_SIZE` 与可选工况标签 `REGIME`：`batch-runner SHAPE TASKS WORKERS CAPACITY PRODUCERS BATCH_SIZE SHORT_WORK LONG_WORK CANCEL_MOD SEED [REGIME]`。它驱动 `TaskScheduler::submitBatch`，四个生产者各拥有互不相交的连续批次区间，被拒时整批重试（绝不逐项拆分重试）。输出包含：accepted/backpressure/dependencyPending/conflict/closed 计数、全部尝试次数、accepted 批次的 caller 观测提交延迟分布（含互斥等待）、API 临界区决策耗时、按成员数摊销的每任务提交延迟、提交阶段/排空阶段墙钟、吞吐、p99 就绪到领取、CPU 与按字节的 RSS，以及串行参考校验与 `exactOnce`。`run.py` 导出 `scheduler.batchMatrix` 两组矩阵：`granular`（容量=任务数，批大小 1/4/64/256/1024/4096/65536，隔离批次粒度效应）与 `bounded`（固定在途容量 128，批大小 1/4/16/64/128，展示整批原子预留与整批重试成本）；`--quick` 为 4096 项、3 次采样且 granular 不含整图批，完整为 65536 项、预热后 5 次独立进程采样。页面“任务图调度”页新增整批对比表与自动摘要。

## 语义与职责

- `native/queue.hpp`：固定环形存储的 Chase-Lev owner LIFO/thief FIFO。所有索引和槽位均为 seq_cst 原子；本平台实际 `is_lock_free()` 写入每行报告。调用方必须保证只有一个 owner。索引是有符号64位，要求生命周期内不会超过 `INT64_MAX-1`，当前限定负载远低于该边界。不支持动态扩容、多 owner、索引回绕、任意对象析构或回收协议。
- `native/test.cpp`：空队列、满队列、owner LIFO、槽位复用，容量1/2/64下反复让owner和4个thief争抢单任务。断言构建未使用 `NDEBUG`。
- `native/runner.cpp`：递增任务集合；owner以突发模式发布并参与消费。每个执行者记录任务与确定性整数payload；结束后对比串行期望checksum，并逐ID检查一次且仅一次。非法ID、重复、丢失或超时直接失败。共享completion计数仅用于终止，不代替最终exact-once判定。
- `native/run.py`：检测 `clang++`/`g++`（统一加 `-Wno-misleading-indentation` 以兼容 GCC 紧凑单行风格），编译全部 6 个原生目标，运行 CLI 契约、队列、任务图与整批接纳测试，执行 36 组压力矩阵、预热、独立进程多次采样、编译器/CPU信息与JSON导出（含 `scheduler.batchMatrix`）。互斥与原子路径用相同任务及payload，串行路径禁用thief。
- `native/scheduler.hpp`：静态 DAG 元数据、前置计数、固定在途容量、多生产者准入、取消传播、阻塞等待和关闭。每个 worker 独占自己的 `WorkDeque` 发布/弹出，其余 worker 只窃取；共享锁只管理图状态、准入与等待，不冒充整个执行器无锁。任务只在全部父任务完成后就绪。除逐项 `submit(id)` 外提供 `submitBatch(ids)`：在同一把 mutex 临界区内完成整批可行性扫描（成员状态、批内/批外依赖、`active + 批大小 <= limit` 的整批容量预留）与一次性提交；返回 `BatchResult{status,admitted,items,admissionNs}`，状态为 accepted/backpressure/dependencyPending/dependencyCancelled/conflict/closed。任何非 accepted 结果都不修改任何任务状态，因此一批要么全部取得准入身份（ready/blocked 并计入在途容量）参加调度，要么完全不产生可执行任务；批内父任务通过代次标记 `batchMark` 识别为同批准入，仍走原有 `remaining` 依赖释放与取消传播。`close()` 与批次调用互斥：观察到 closed 的批次直接返回 closed 且零变更，而 close 的 pending→rejected 清扫在同一锁内完成。
- `native/scheduler-test.cpp` / `native/scheduler-runner.cpp`：覆盖依赖、取消、容量、关闭和 1 万项竞争测试；基准将全部完成结果与串行拓扑参考逐项比对，并导出每个任务的最终状态。取消已运行任务时让当前原子任务结束，但取消尚未运行后代；未被领取的就绪任务以墓碑方式排空。关闭后未提交任务记为拒绝，已准入任务继续收敛。
- `native/batch-test.cpp` / `native/batch-runner.cpp`：整批接纳的专项测试与粒度基准。测试覆盖确定性的“大批超容量整体拒绝且零状态变更”、容量恰好/不足、重复 ID 与越界抛错、单批钻石/链依赖与跨批依赖、批外父任务 pending、取消传播（含长任务运行中取消）、1 万项 4 生产者批次竞争，以及 30 轮“并发批次生产者 + 随机延迟 close”竞态；每轮按批次记录最终结局并断言：accepted 批的全部成员只能是 completed/cancelled，closed 结局批的全部成员只能是 rejected——不存在“报告拒绝但部分任务已完成”的批次。该测试在 g++ `-O2` 连跑 15 次与 ASan+UBSan 下通过；本容器的 seccomp 阻止 TSan 所需 `personality(ADDR_NO_RANDOMIZE)`，TSan 未能运行（环境限制，不以 ASan 替代）。
- `src/domain.ts` / `src/App.tsx` / `src/SchedulerView.tsx`：校验报告字段与计数一致性（含批次 `acceptedBatches=batchCount`、`batchCalls=accepted+retry`、重试四分类求和、checksum 与延迟统计）、分开呈现真实吞吐、压力结果、整批粒度对比、ABA夹具及运行环境。无策略切换，避免策略改变完成集合。

## 测量口径

计时覆盖队列操作、payload、预留vector写入、共享completion计数及线程join；线程创建和预分配不计入，线程启动栅栏之后计时。任务记录有成本，因此这些数字是本实验端到端吞吐，不是裸队列操作峰值。每worker预留最多N个ID，空间上限随 `N × (thieves+1)` 增加。峰值RSS由 `getrusage` 实测，包含整个进程、线程、记录缓冲区、校验数组，不能称为队列自身内存。各sample单独进程，避免前一组峰值污染。未绑定CPU，系统噪声与调度影响会反映在重复数据；未取得跨架构、NUMA或硬件计数器结果。

所有任务使用固定、可重复输入；没有伪随机性能故事。压力矩阵覆盖0/1/10万任务、0/1/4/8 thieves和1/2/64槽。基准为10万任务、1024槽、0/64次payload运算，串行、mutex及atomic两种thief数量。吞吐快慢按报告事实呈现；原子实现不保证比互斥实现快。

任务图基准另覆盖独立任务、树和双父分层图，4 个生产者、4 个 worker、128 项在途容量、短/长任务混合；完整运行每组 65,536 项、预热后 5 次独立进程采样，quick 每组 4096 项、3 次采样。计时包含线程创建、提交、依赖释放、领取与结果提交；串行参考计算和最终逐项校验在计时之外。进程 CPU、p99 就绪到领取、吞吐与整个进程 RSS 必须一起阅读；它们不是外部产品 SLO，也不能从旧的纯队列基准外推。

整批粒度对比使用同一独立图（65,536 项、4 worker、4 生产者、短任务 0 轮/每 8 项一个 64 轮长任务、种子 1），每个批大小都是预热进程 + 5 个独立进程采样。`granular` 工况容量取任务数，因此任何批次都能原子预留、没有容量重试：实测小批 B=1 时墙钟几乎全部花在 65,536 次加锁批次调用上（提交阶段约 20–23 ms，每批中位约 0.08 µs、摊销约 0.08 µs/项，吞吐约 2.7–3.2×10⁶ 任务/s）；随着 B 增大，每批延迟随批内标记与提交线性增长（B=65,536 单批中位约 274–281 µs），但摊销提交成本降到约 0.004–0.007 µs/项，墙钟转为执行/排空主导（约 5–10 ms，吞吐约 7.4–13.3×10⁶ 任务/s，峰值随采样落在 B=64–256 一带，B=1024 与整图批也接近）。`bounded` 工况容量固定 128 且 B≤128：整批预留要求 `active+B≤128`，放不下时整批返回 backpressure 并由生产者整批重试，中位非接纳调用数随 B 变化（B=1 约 3 千次，B=16/64 约 0.9–1.1 万次，B=4/128 约 1.1–1.6 万次），吞吐回落到约 1.2–2.3×10⁶ 任务/s；B=16 在该工况下最好，B=128 接近“单批占满在途容量”的串行化效应。峰值 RSS 所有行约 12.6–16.2 MiB：granular 容量=65,536 使 4 个 worker 的环形槽各按 65,536 分配（约 2 MiB），且 B=1 时三个延迟样本向量各保留 65,536 个 uint64（测量记录成本，已计入 RSS 与墙钟）；批越大样本越少，记录内存越低。这些数字来自本容器 Linux/g++ 12.2、10 逻辑 CPU、未绑核的导出（见 `public/native-results.json` 的 `scheduler.batchMatrix` 与页面表格；`npm run check` 会重新采样覆盖），重复采样的离散度本身就是结论的一部分；它们比较的是同一套带记录成本的端到端路径，不是队列或准入原语的裸峰值。

## ABA与回收边界

独立双线程夹具真实操作原子槽令牌：读者观察A，另一个线程写B再写A，旧值CAS成功；带代次令牌CAS拒绝。栅栏强制真实的线程交错。该夹具演示身份复用风险，不释放任何对象、不进行释放后解引用，不等于对队列实际ABA漏洞的证明。环形槽始终存活至所有线程join，因此基线不需要动态内存回收。**未实现 Hazard Pointers 或 Epoch，禁止声称支持它们。** 该夹具与队列任务完成集合完全独立。

## 题目状态

旧题面已移至项目外 `../.pinru-audits/adjustment-20261209/adc-009/historical/`，根目录目前没有成文新题。外部审计目录存放日志、测量与研究方向；P5独立困难复核和P6完整解题轨迹均待执行。新任务图基线已含普通依赖、并行准入、取消和休眠唤醒能力，旧研究方向须重新判缺口，不能沿用此前负载或预算。C++内核运行通过不代表研究方向已通过困难验收。

项目根目录已有[10 条 0-1 与 5 条 Feature 提示词文档](adc-009_提示词_1209.md)，采用可直接使用的标准题面版式。验收状态、预算与 P5/P6 证据单独记录在项目外审计。
