# PostgreSQL 复制槽清理演练 API

值班 DBA 的复制槽清理"沙盘"：录入当前 WAL 边界、复制槽与订阅确认位点，服务计算每个槽的
WAL 占用、最早保留点、预计可释放范围，并生成清理预览。清理只允许针对**明确停用
（disabled）且不再被在线/停顿订阅引用**的槽；确认时任何位点、槽状态或 WAL 边界变化都会
让整次请求被拒绝，数据库保持原样。执行失败或进程重启不会留下半完成的删除状态。

- Swagger 操作入口：`http://localhost:8000/docs`
- 可视化演练控制台：`http://localhost:8000/demo`
- 原始库存 JSON：`GET /api/inventory`；事件流：`GET /api/state`
- 逻辑槽长事务演练：`GET /api/drill`（详见下文「逻辑槽长事务演练」一节）

## 启动

```bash
docker compose up --build        # 等价于 docker compose up --build -d
# 打开 http://localhost:8000/docs
```

数据存放在命名卷 `drill-data`（`/data/drill.db`）。默认演示数据已就绪；
`PREVIEW_TTL_SECONDS`（默认 900）控制预览有效期，`ENABLE_DEMO=false` 可关闭注入接口，
`SEED_DEMO=false` 可关闭演示数据自动播种。

本地不使用 Docker 时：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

## /docs 演示路径

1. `GET /api/inventory`：查看 5 个演示槽、各自占用（`restart_lsn` 决定保留量）、
   订阅、`eligible` 与 `blocking_reasons`（含 `source` 字段指出占用/阻断来源）。
2. `POST /api/previews`，body `{"slot_names": ["slot_old_metrics"]}`：得到预览、
   `fingerprint`、`reclaimable_range`、`detach_subscriptions`。
3. **过期确认**：
   - 漂移：`PUT /api/cluster` 改 WAL 边界（或 `PATCH /api/slots/...`、注入订阅停顿），
     再 `POST /api/previews/{id}/confirm` 带上指纹 → `409 preview_stale`，
     `detail.changes` 列出逐字段 before/after，**一个槽都不删**；
   - 过期：`POST /api/demo/previews/{id}/expire` 后再确认 → `409 preview_expired`。
4. **失败保留**：`POST /api/demo/cleanup-failure?slot_names=slot_old_metrics`，
   新建预览并确认 → `200` 但 `ok=false, status=failed`；槽、订阅绑定、WAL 边界均不变，
   `GET /api/inventory` 中该槽 `pending_cleanup.status=failed`。清除注入
   （`DELETE /api/demo/cleanup-failure`）后重新预览即可成功。
5. **崩溃/重启**：`POST /api/demo/crash-before-commit` 后确认 →
   删除事务未提交、库存不变；`POST /api/demo/recover`（或重启容器）把
   `applying` 收敛为 `failed`，仍然没有任何槽被删除。
6. **订阅停顿/恢复**：`POST /api/demo/subscriptions/sub_audit/stall` 让订阅进入
   stalled（仍阻断清理）；`.../resume` 恢复为 online（**仍然阻断**）。只有显式
   `disabled` 且解绑的订阅不阻断。
7. `POST /api/demo/reset` 重置演示数据。

## 逻辑槽长事务演练（`/docs` 标签「逻辑槽事务演练」）

场景：订阅已经确认了较新的提交，WAL 却还占着空间——值班 DBA 要查出是哪笔
事务拖住了逻辑槽的 `restart_lsn`。演练只使用**一个未绑定订阅的活跃逻辑槽**
（`slot_drill`，`drill_managed=1`，与普通库存同处 `slots` 表）。

### 规则

- **开演**（`POST /api/drill/start`）：槽的保留起点 `restart_lsn` 与确认位点
  `confirmed_flush_lsn` 都精确落在当前 WAL 边界上；槽为 active、无订阅引用。
- **录入**：每笔事务的首条变更（`.../change`）、提交（`.../commit`）、回滚
  （`.../abort`）都要带事务编号（xid），服务分配 LSN 并记录。每条新记录的
  LSN 都越过当前 WAL 边界（边界 +1 MiB），录入后边界随之推进；LSN 全局唯一。
- **确认位点**（`POST /api/drill/feedback`）：只能前进，且只能落在**一笔已
  存在的提交位点**上；回拨、原地不动、指向不存在的提交都返回 409。
- **保留起点**（查询用聚合计算，不重放记录流）：

  ```
  restart_lsn = min(confirmed_flush_lsn,
                    所有 open 事务的首条变更 LSN,
                    所有 committed 但提交位点 > confirmed_flush_lsn 的事务的首条变更 LSN)
  ```

  回滚事务一旦 abort 立即不再占 WAL；已提交且提交位点被确认覆盖的事务也不再
  占 WAL。库存（`GET /api/inventory`）的槽位 `drill.blocking_xacts` 直接标出
  阻塞事务，清理预览与库存共用同一个保留起点。
- **原接口守卫**（演练期间）：
  - `PATCH/DELETE /api/slots/slot_drill` → 409 `drill_slot_protected`；
  - 给演练槽绑定订阅（创建/改绑）→ 409 `drill_slot_protected`；
  - 通用建槽接口不能占用 `slot_drill` 名字；
  - `PUT /api/cluster` 回拨 WAL 边界 → 409 `drill_boundary_no_rewind`
    （向前推进仍允许，边界由录入记录自动推进）。
- **一致性与持久性**：录入与确认在同一事务内落库（记录、事务状态、边界、
  restart_lsn、revision 一起生效），库存读到的是同一份已提交状态；任何校验
  失败整体回滚、保持原状。所有状态持久化在 `drill-data` 卷，重启后
  `GET /api/drill` 可接着演练（启动时按事务元数据重算一次 restart_lsn 收敛）。

### /docs 试跑路径

1. `POST /api/drill/start`：确认返回的两个 LSN 都等于当前 WAL 边界。
2. `POST /api/drill/transactions/1001/change`，body `{"xid":"1001"}`：
   长事务开始，边界前进、restart 被拖在它的首条变更上。
3. `.../1002/change` 再 `.../1002/commit`：另一笔短事务提交。
4. `GET /api/drill` 取 1002 的 `commit_lsn`，`POST /api/drill/feedback`
   确认该位点：确认位点前进，但 `retention.blocking_xacts` 仍是 open 的 1001。
5. `GET /api/inventory`：`slot_drill` 的 `drill.blocking_xacts` 标出 1001，
   `occupancy.retention_lsn` 与预览/`GET /api/drill` 的 restart 完全一致。
6. `POST /api/drill/transactions/1001/abort`：回滚长事务，阻塞清空，
   restart 立即追平 confirmed_flush_lsn。
7. `POST /api/drill/finish` 结束（默认拒绝在还有 open 事务时结束，
   `?force=true` 可强制）。`/demo` 控制台第 2b 区提供同流程的按钮。

## 数据模型与规则

- `cluster`：单行，`wal_boundary_lsn` 为当前 WAL 边界。
- `slots`：`restart_lsn` 决定 WAL 保留起点（占用来源），`confirmed_flush_lsn`
  为订阅消费位点（滞后参考）；`active`、`disabled`、`wal_status` 参与安全判定。
- `subscriptions`：`status ∈ {online, stalled, disabled}`；`online` / `stalled` 都是
  活跃引用，阻断清理；`disabled` 必须不绑定槽（`slot_name` 为空），清理它引用的槽时
  会在同一事务里解绑。
- 可清理判定（任一不满足即阻断）：`active=false`、`disabled=true`、
  不被非 disabled 订阅引用、位点不超过 WAL 边界（`invalid_position`）。
- 占用与释放：每槽 `boundary - restart_lsn`；最早保留点取所有槽 `restart_lsn` 最小值；
  清理后最早保留点取剩余槽最小值，差额即预计可释放区间（按 LSN 估算，不含 16MiB
  WAL 段对齐误差，响应中有说明）。
- 演练扩展表：`drill_state`（演练开关与槽名，单行）、`drill_xacts`（每个事务
  一行：xid、status、首条变更 LSN、提交 LSN）、`drill_records`（change/commit/
  abort 记录流，LSN 唯一，仅作审计，不参与保留点计算）；`slots.drill_managed`
  标记演练托管槽。保留点只对 `drill_xacts` 做聚合，不扫描/重放记录流。

## 一致性 / 崩溃安全设计

- 预览保存**安全性关键字段**的 SHA-256 指纹（位点、槽类型、active/disabled、
  wal_status、订阅绑定与状态、WAL 边界）。备注、时间戳、revision 不参与指纹。
- 确认采用两段写入：
  1. 校验过期/回传指纹/现网指纹/可清理性，并提交 `preview → applying` 声明；
  2. 单事务内重新校验指纹、解绑 disabled 订阅、删除槽、置 `completed`、递增 revision。
- 第 2 段是原子的：注入失败会整体回滚并把预览标为 `failed`（需要重新生成预览）；
  进程在提交前死亡只会留下 `applying`，启动时 `recover_interrupted` 将其收敛为
  `failed`，**不会留下删除了一半的库存**。删除语句本身还带
  `AND active=0 AND disabled=1` 前置条件，并有 `ON DELETE RESTRICT` 外键兜底。
- 预览一次性使用：`completed` 重复确认幂等返回 `already_applied=true`；
  `failed/rejected/expired/cancelled/applying` 不能再次确认。
- 所有写操作在单进程内串行（`RLock`）+ `BEGIN IMMEDIATE`，单容器部署下无并发写竞态。

## 测试

```bash
pip install -r requirements-dev.txt
python -m pytest tests -q
```

覆盖：LSN 解析、占用/最早保留点/可释放区间、阻断规则、指纹稳定性；API 的录入与校验、
预览确认成功、指纹错误、WAL 边界/槽/订阅漂移整批拒绝、预览过期、混合批次含阻断槽整批拒绝、
订阅停顿阻断与恢复、注入清理失败回滚、提交前崩溃与恢复、演示接口开关、SQLite 层
原子性与外键约束；逻辑槽演练的保留点纯函数（open/未确认提交/回滚/已确认提交）、
开演齐平边界、记录越界推进、反馈位点规则、原接口守卫、交错录入一致性、失败回滚、
预览共用保留起点、重启续演与结束/重置；以及按文档走一遍的两套 storyboard 场景。

## 已完成 / 已验证 / 未完成

已完成：上述 API、计算、两段式事务确认、恢复扫描、故障注入、`/docs` 与 `/demo` 页面、
逻辑槽长事务演练（开演/录入/提交/回滚/反馈/库存标阻塞/守卫/重启续演）、
Dockerfile 与 Compose、测试套件。

已验证：`python -m pytest tests -q` 全部通过（72 项）；在本地以真实 uvicorn 进程
启动后，通过 HTTP 走通库存 → 预览 → 漂移拒绝 → 注入失败保留 → 清理成功 →
重启后历史保留；并完整走通逻辑槽演练：开演两点齐平边界 → 长事务拖住 restart →
长事务期间确认另一笔提交 → 回滚长事务后保留点追平 → 原接口三类改写均被 409
拒绝 → 失败请求回滚后状态逐字节不变 → 杀掉进程用同一数据库重启后续演成功；
另用旧版 schema（无 `drill_managed` 列、无演练表）的数据库验证了启动自动迁移。

未完成 / 已知限制：

- 容器镜像**未在本环境实际构建**（沙箱内没有 docker CLI），`Dockerfile`/Compose
  仅经静态检查；首次 `docker compose up --build` 需联网安装依赖。演练功能不需要
  新的系统依赖或卷，沿用现有镜像与 `drill-data` 卷即可。
- 数据是演练/模拟库存，不会连接真实 PostgreSQL 执行 `pg_drop_replication_slot`；
  若要接入真实库，需要在阶段 2 用 `pg_drop_replication_slot` 替换本地 DELETE，
  并把确认语义映射到真实事务（PG 的 DDL 在事务内可回滚）。
- 演练的 LSN 由服务按「当前边界 +1 MiB」自动分配，不支持调用方自带 LSN；
  这保证了「新记录必须越过当前边界」的不变量，代价是不能复刻任意 LSN 间隔。
- 单实例假设（进程内 RLock）；多副本部署需要改为数据库行锁/租约。
- 无鉴权与审计账号体系（演练环境），生产接入需前置 SSO/网关与操作人记录。
- 预估可释放量为 LSN 区间估算，未模拟检查点、WAL 段回收与 `max_wal_size` 行为。
