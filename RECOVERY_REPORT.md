# 回收流程修复报告：子进程退出后的作业结果判定

日期：2026-12-04
范围：`app/pool.py` 回收流程为主，配套故障注入、API 演示与回归测试。

## 1. 需求（验收口径）

本地 CI 的子进程接到测试作业后可能退出，导致作业一直停在 `queued` / `running`。
修复回收流程后必须满足：

1. CI 始终用 `POST /jobs` 返回的**原作业 ID** 查询结果，回队不换 ID。
2. 进程退出前发出的**开工确认**（`claimed`）和**完工回报**（`completed`），
   即使到回收时才被读到，也必须据此判定作业结果。
3. 没有开工确认的作业 → **自动回队**（同一 ID，由其他子进程重跑）。
4. 已确认开工但没有完工回报的作业 → **标为 failed**，错误信息写明进程退出，
   **不再自动重跑**。
5. 确认进程退出后才归还名额；释放后同一 tick 内其他子进程照常领活、补位。
6. 用 Docker Compose 启动，并提供可运行的 API 演示；交付前实测三种情况：
   开工确认前退出、开工确认后退出、回收时仍有完工回报待读。

## 2. 根因

修复前的回收链路 `_reap_workers()` → `_forget_worker()` → `_recover_orphaned_tasks()`
有三个叠加缺陷，正好对应“作业有时一直排队/运行中”：

1. **回收时不冲刷事件管道。** 每个 tick 的顺序是
   `_drain_events()` → `_reap_workers()` → 派发 → 扩容。子进程在“本轮 drain
   之后、reap 之前”的窗口里发出 `claimed`/`completed` 并退出时，事件仍留在
   事件管道里；旧 `_forget_worker` 直接关闭管道并删除 worker 记录，报告被丢弃。
2. **孤儿扫描读错了管道、且不看作业状态。** 旧 `_recover_orphaned_tasks` 去轮询
   `task_conn`（父→子的任务下行管道），但子进程从不在该管道上发消息；子进程
   退出后该端 EOF，`recv()` 抛 `EOFError` 立即 return，RUNNING→failed 的分支
   实际是死代码。真正的关联关系是派发时写入的 `Job.claimed_by`。
3. **卡死状态被派发/扩容永久忽略。** 派发时作业仍是 `queued` 但已置
   `claimed_by=<worker>`；`claimed` 事件没被应用时，作业保持
   `queued + claimed_by`，而 `_dispatch_pending` 跳过 `claimed_by` 非空的作业，
   `_spawn_for_queue` 的 `undelivered` 也只统计 `claimed_by is None` 的作业
   —— 于是作业永远排队。`claimed` 已应用而 `completed` 丢失时，作业永远
   `running`。

修复前用等价的崩溃子进程（fork + 注入三种退出点）驱动旧回收逻辑，复现输出：

```
[before_claim]
  job status=queued claimed_by=worker-1 attempts=0 in_pending=False workers=0
  job events: ['job_dispatched']                       # 永远排队
[after_claim + drained]
  job status=running claimed_by=worker-1 attempts=1 in_pending=False workers=0
  job events: ['job_dispatched', 'job_started']        # 永远运行中
[complete_pending]
  event pipe readable at reap before drain: True       # 完工回报确实还在管里
  job status=queued claimed_by=worker-1 attempts=0 ...
  job events: ['job_dispatched']                      # 回收时被丢弃
```

## 3. 修复内容

### 3.1 回收流程重写（`app/pool.py`，核心）

`_forget_worker()` 现在按固定顺序回收一个**已确认死亡**的 worker：

1. `proc.join(0)` 取 `exitcode`；`_reap_workers()` 只处理 `proc.is_alive()`
   为假的进程（`is_alive()` 内部会 `poll()` 收尸）。若仍存活则直接返回，
   **不删记录、不还名额**。
2. **`_flush_worker_events()`：对该 worker 的事件管道做一次非阻塞最终排空**
   （新增 `_drain_one_event()` 复用统一的单事件读取/处理）。回收时读到的
   `claimed` 会把作业置为 RUNNING（计入 `attempts`），读到的 `completed` 会
   直接把原作业置为 succeeded/failed 并记录 `duration_ms`；排空到 EOF/无数据
   为止。若回收阶段确实读到了事件，记录 `worker_events_read_at_reap`
   （含 count），便于观测。
3. **`_recover_worker_jobs()`：按 `Job.claimed_by == 死 worker` 扫描作业并按
   状态裁决**（取代读错管道的 `_recover_orphaned_tasks`）：
   - `queued`（开工确认未被应用，含“确认在回收冲刷时才读到”之外的情况）：
     清 `claimed_by`，把同一 `job.id` `appendleft` 回 `_pending`，发
     `job_requeued{reason:"start_confirmation_missing", exitcode}`；
     同时清空该作业上一次性的 `fault` 注入标记，保证补跑执行真实作业。
   - `running`（开工确认已应用、但没有终态回报）：置 `failed`，
     `error="worker process exited before reporting completion
     (worker_id=..., exitcode=...); job was confirmed started and is not
     auto-retried"`，`jobs_failed += 1`，发 `job_failed_worker_exited`；
     **不回队、不重跑**。
   - 终态（succeeded/failed/cancelled）：绝不覆盖——迟到的完工回报已在第 2 步
     或常规 drain 中生效。
4. 最后才 `self.workers.pop(worker_id)`（名额归还，`slots.used = len(workers)`
   随之下降）并关闭管道、发 `worker_slot_released`（含 exitcode 与释放后
   槽位数）。同一 tick 随后执行 `_dispatch_pending()`（回队作业可立即派给空闲
   worker）和 `_spawn_for_queue()`（按 `limit - len(workers)` 补位），
   其他子进程不受影响。

配套加固：

- `_drain_events()` 重构为逐 worker、逐事件的 `_drain_one_event()`；
  recv 遇到 EOF/OSError 不再提前关闭连接（交给回收统一关闭），语义更清晰。
- 停机强制路径在 `terminate()+join(1)` 后若 `exitcode is None` 再
  `kill()+join(1)`，确保 `_forget_worker(reason="force_terminated")` 时
  进程确已退出。
- `PoolManager.submit()` 新增 `fault` 参数并校验；派发消息携带
  `{"job_id","kind","fault"}`（`app/pool.py`）。

### 3.2 三种退出点的可复现注入（`app/models.py`、`app/worker.py`、`app/main.py`）

为让三种情况可被 API 演示和自动化测试确定性地复现，新增**按作业一次性**的故障
指令（不是改 worker 全局设置，因此同一 worker 可正常跑其他作业）：

| `fault` 值 | 子进程行为 | 退出码 | 期望回收裁决 |
|---|---|---|---|
| `exit_before_claim` | 收到任务后、发 `claimed` 前 `os._exit` | 21 | 原作业回队，健康 worker 补跑成功，`attempts=1` |
| `exit_after_claim` | 发出 `claimed` 后 `os._exit`（无完工回报） | 22 | 原作业 failed，错误写明进程退出，不重跑，`attempts=1` |
| `exit_after_complete` | 跑完作业、发出 `completed` 后立即 `os._exit` | 23 | 回收冲刷读到完工回报 → 原作业 succeeded，`duration_ms` 保留 |

`POST /jobs` 请求体新增可选 `fault` 字段（Pydantic `Literal` 校验，非法值
422）；作业视图 `GET /jobs/{id}` 增加 `fault` 字段（回队后该一次性标记被清空）。
正常作业不传该字段，行为与之前完全一致。

### 3.3 可运行 API 演示与 Compose

- 新增 `scripts/recovery_demo.py`（仅用标准库 urllib）：对运行中的服务依次
  跑三个场景，**全程用提交返回的原 job id 轮询**，断言最终状态、`attempts`、
  错误文案、事件轨迹、2 秒静默后 failed 不变、并发普通作业全部成功、最终槽位
  归零且 `peak_slots <= limit`；任一断言失败退出码非 0。支持
  `BASE_URL` 环境变量与 `--base-url`。
- `docker-compose.yml` 新增一次性服务 `recovery-demo`（`depends_on: pool
  (service_healthy)`，`BASE_URL=http://pool:8000`，命令
  `python scripts/recovery_demo.py`，`restart: "no"`）。
- `Dockerfile` 增加 `ENV PYTHONPATH=/app`（保证控制台脚本启动的 uvicorn 及
  spawn 子进程都能导入 `app` 包）并 `COPY scripts ./scripts`。
- `README.md` 新增“Crash recovery and reclamation contract”与恢复演示章节，
  更新设计说明、测试说明与限制。

### 3.4 回归测试

- `tests/test_pool.py` 新增 6 个测试（含辅助函数）：
  - `test_exit_before_start_confirmation_requeues_same_job`：不启动 supervisor，
    手动驱动到回收，断言回队、原 ID 不变、`claimed_by` 清空、fault 清空；
    再启动 supervisor，补跑成功且 `attempts==1`、`jobs_failed==0`。
  - `test_exit_after_claim_already_drained_marks_failed_no_rerun`：先 drain
    应用开工确认（RUNNING/attempts=1）再回收，断言 failed、错误含退出码 22、
    启动 supervisor 静默 0.5s 后状态/attempts 不变。
  - `test_start_confirmation_still_buffered_at_reap_is_applied`：回收前不读
    管道并断言 `event_conn.poll() is True`，回收冲刷应用迟到确认后判 failed，
    且有 `worker_events_read_at_reap` 事件。
  - `test_completion_report_unread_at_reap_decides_succeeded`：回收前确认
    事件管道可读（claimed+completed 均未读），直接 `_reap_workers()`，
    断言作业 succeeded、`duration_ms>=30`、回收冲刷 count>=2、槽位释放事件
    exitcode=23、`jobs_completed==1`。
  - `test_supervisor_loop_handles_all_exit_points_and_other_jobs_continue`：
    真实 supervisor 并发跑 3 个故障作业 + 2 个普通作业，断言三种裁决、
    普通作业各 `attempts==1`、`jobs_failed==1`、`peak_slots<=3`、最终缩容到 0。
  - `test_submit_rejects_unknown_recovery_fault`。
- `tests/test_api.py` 新增 `wait_job()` 与
  `test_worker_exit_recovery_contract_over_http`：经 TestClient 走完整 HTTP
  链路验证三场景与非法 fault 的 422。

## 4. 实测结果

### 4.1 自动化测试

环境：本机 Debian 12 / Python 3.11.2（沙箱无 Docker、无系统依赖，已用
get-pip 引导 pip 并按 `requirements.txt` 安装 fastapi 0.115.6、uvicorn 0.34.0
及 pytest/httpx）。

- 修复前基线：`python -m pytest tests -q` → **15 passed**（旧测试全绿，
  但不覆盖崩溃回收）。
- 修复后全量：`python -m pytest tests -q` → **22 passed**（14.1s）。
- 新增 6 个 pool 恢复测试连续重复 3 次：每次 **6 passed**（约 2.3s/次），
  无时序抖动。

**变异验证（证明新测试能抓到旧缺陷）**：把修复后的工程复制到 `/tmp/ws_mut`，
仅将 `app/pool.py` 的回收段换回修复前实现（保留 fault 注入与新测试），运行
新增恢复测试：

```
FAILED test_exit_after_claim_already_drained_marks_failed_no_rerun
FAILED test_start_confirmation_still_buffered_at_reap_is_applied
FAILED test_completion_report_unread_at_reap_decides_succeeded
FAILED test_supervisor_loop_handles_all_exit_points_and_other_jobs_continue
...
FAILED test_exit_before_start_confirmation_requeues_same_job
>       assert job.claimed_by is None
E       AssertionError: assert 'worker-1' is None
```

即 5 个契约测试在旧回收逻辑下全部失败，在修复后全部通过。

### 4.2 修复前后的同脚本对照（真实 PoolManager + 真实管道）

`/tmp/repro_bug.py` 用 fork 崩溃子进程在三个点退出、手动驱动回收：
修复前三种情况分别卡死（见第 2 节输出）；修复后同一脚本输出：

```
[before_claim]
  job status=queued claimed_by=None attempts=0 in_pending=True workers=0
  job events: ['job_dispatched', 'job_requeued']
[after_claim + drained]
  job status=failed claimed_by=worker-1 attempts=1 in_pending=False workers=0
  error=worker process exited before reporting completion
        (worker_id=worker-1, exitcode=22); ... not auto-retried
  job events: ['job_dispatched', 'job_started', 'job_failed_worker_exited']
[complete_pending]
  job status=succeeded claimed_by=worker-1 attempts=1 duration ...
  job events: ['job_dispatched', 'job_started', 'job_finished']
```

### 4.3 可运行 API 演示（本地 uvicorn，与 Compose 相同的启动命令/环境变量）

以
`MAX_WORKERS=3 FAST_JOB_SECONDS=0.1 SLOW_JOB_SECONDS=0.3
IDLE_TIMEOUT_SECONDS=1.0 SUPERVISOR_TICK_SECONDS=0.01
python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8011`
启动（Dockerfile 的 CMD 即 `uvicorn app.main:app`，Compose 注入同名环境变量），
运行 `python3 scripts/recovery_demo.py --base-url http://127.0.0.1:8011`：

```
[case 1] worker exits BEFORE start confirmation
  fault job id (CI keeps polling this): job-0001-7509dd
  fault job final: status=succeeded attempts=1
      event job_requeued worker=worker-2 {"reason": "start_confirmation_missing", "exitcode": 21}
      event job_started worker=worker-1 {"wait_seconds": 0.097}
      event job_finished worker=worker-1 {"status": "succeeded", "duration_ms": 100}
  all 3 concurrent normal jobs succeeded with attempts=1 (other subprocesses kept taking work)
[case 2] worker exits AFTER start confirmation, no completion report
  job id ...: job-0005-c7ab3d
  job final: status=failed attempts=1
  error: worker process exited before reporting completion (worker_id=worker-1, exitcode=22); ...
  after 2s quiet wait: status=failed attempts=1
[case 3] completion report sent before exit, possibly read at reap
  job id ...: job-0006-75a85d
  job final: status=succeeded attempts=1 duration_ms=100
[final pool status]
  slots used=0/3 (...)
  jobs: {"total": 6, "queued": 0, "running": 0, "succeeded": 5, "failed": 1, ...}
  counters: {"spawned_total": 7, "jobs_completed": 5, "jobs_failed": 1, "peak_slots": 3, "jobs_delivered": 7}
all recovery scenarios passed ...
DEMO_EXIT=0
```

- 同一服务上再跑两次（含完全模仿 Compose 服务的
  `BASE_URL=http://127.0.0.1:8011 python3 scripts/recovery_demo.py` 环境变量
  方式）均 `EXIT=0`；第二轮累计 `total=12 / succeeded=10 / failed=2`，
  每轮恰好 5 成功 1 失败、`peak_slots=3`，无状态串扰。
- 说明：在真实 10ms tick 的常驻 supervisor 下，case 3 的完工回报通常会被常规
  drain 先读走（演示脚本会打印 note）；“回收时管道里仍有待读回报”这一确切
  时序由确定性 pytest
  `test_completion_report_unread_at_reap_decides_succeeded`（回收前断言
  `event_conn.poll() is True`）和 4.2 的对照脚本直接证明；若回收冲刷确实读到
  事件，事件流中会出现 `worker_events_read_at_reap`。

### 4.4 原有完整演示无回归

另起干净服务（端口 8012，`MAX_WORKERS=4`）运行原 `scripts/demo.py`：

```
[1] submit 10 slow jobs (burst) ... every job attempts=[1]
[2] wait for idle scale-down ... scaled to zero slots used=0/4
[3] race: jobs arrive while every slot is exiting
  new jobs waited 1.10s..1.10s (slots were released only after exit delay)
  peak slots across run = 4 (limit 4)
[4] simulated start failure and automatic recovery
  start_failures_total=1 ... jobs_failed=0 (must be 0)
  failure events: 1; each job ran once: [1]
all demo checks passed
DEMO_EXIT=0
```

### 4.5 Docker Compose 校验

沙箱内没有 docker 守护进程/CLI，账号 uid=1000 且无 sudo，无法实际
`build/up`。已下载官方 Docker Compose v2.32.4 独立二进制（仅 `config` 不需要
引擎）执行
`docker compose --project-directory /workspace -f docker-compose.yml config`，
YAML 插值、`pool` 与新增 `recovery-demo` 服务、`depends_on: pool:
condition: service_healthy`、`BASE_URL`、命令与端口均正确渲染；PyYAML 解析通过。
镜像 Dockerfile 仅基于 `python:3.12-slim` 安装 `requirements.txt`（本机已在
Python 3.11 用同一锁定版本成功安装，pydantic-core/uvloop/httptools 等均提供
cp312 wheel）。

## 5. 改动文件清单

| 文件 | 改动 |
|---|---|
| `app/pool.py` | 核心：回收前最终冲刷事件管道；按作业状态执行回队/失败/保留终态策略；槽位在确认死亡且恢复完成后才释放；`submit(fault=...)` 与派发携带 fault；停机 kill 兜底 |
| `app/models.py` | 新增 fault 常量/退出码映射；`Job.fault` 字段并进入作业视图 |
| `app/worker.py` | 三个故障点注入（`os._exit` 21/22/23），正常作业协议不变 |
| `app/main.py` | `POST /jobs` 新增 `fault` 可选字段（422 校验）并透传 |
| `scripts/recovery_demo.py` | 新增：三场景 API 演示，原 ID 轮询，失败退出码非 0 |
| `tests/test_pool.py` | 新增 6 个回收契约测试（含 4 个确定性/实时集成） |
| `tests/test_api.py` | 新增 HTTP 三场景恢复测试与 `wait_job` 助手 |
| `docker-compose.yml` | 新增 `recovery-demo` 一次性服务 |
| `Dockerfile` | `PYTHONPATH=/app`；`COPY scripts` |
| `README.md` | 回收契约、恢复演示、测试与限制文档更新 |
| `RECOVERY_REPORT.md` | 本报告 |

未改动 `app/config.py`、`requirements.txt`、`pytest.ini` 及原有业务时序参数。

## 6. 未完成项 / 限制

1. **未在本沙箱真正执行 `docker compose build/up`**：环境无 Docker 引擎且无
   提权途径。已用 Compose v2 `config` 做真实配置校验，并用与容器相同的
   uvicorn 启动命令和同名环境变量在本机实测两个演示与全部测试；建议在有
   Docker 的环境执行一次：
   ```bash
   docker compose up --build -d pool
   docker compose run --rm recovery-demo     # 期望退出码 0
   docker compose logs recovery-demo
   python3 -m pytest tests -q
   docker compose down
   ```
2. 本机实测 Python 为 3.11，而镜像为 `python:3.12-slim`；依赖为锁定版本且
   带 cp312 wheel，风险低，但容器内端到端仍以第 1 条的实际运行为准。
3. `fault` 字段与 `recovery_demo.py` 是**验证/演示钩子**（用 `os._exit` 模拟
   崩溃），不是生产 CI 的执行器；真实 CI 中 OOM/SIGKILL/段错误等死亡方式由
   同一套“冲刷 + 状态裁决”覆盖，但本次未通过 HTTP 额外注入 SIGKILL 变体
   （确定性测试使用真实 spawn 子进程 + `os._exit`，回收路径与死因无关）。
4. 沿用项目既有约束：作业状态仅在内存，API 重启丢失历史；单 supervisor、
   子进程协议非多主机；`fast/slow` 为固定睡眠。这些不在本次修复范围。
5. 按约定未执行 git commit（用户未要求）；所有改动位于工作区，`__pycache__`
   等已被 `.gitignore` 覆盖。
