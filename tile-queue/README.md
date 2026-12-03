# 图块校验队列（tile-validation-queue）

供离线渲染团队共享的图块校验队列。提交方登记一段连续图块编号（作业），多个独立工作进程各自领取区间、从项目夹具计算结果并分批提交；服务逐块校验，原始范围内全部结果持久确认后作业才显示完成。调度员可以对慢进程切尾、交还，全队列领取份数有上限。

纯 TypeScript + Node.js（≥ 22.18，直接运行 `.ts`，无需构建），零运行时依赖，状态持久化在本地 JSON 文件（原子写）。所有调度记录都是**区间级**的：十亿编号的作业也只有几条记录。

## 概念

| 概念 | 说明 |
| --- | --- |
| 作业 Job | 一段连续图块编号 `[start, end]`。创建时产生一个可领取段。 |
| 段 Segment | 作业的一个可领取部分（区间）。状态：`available` / `leased` / `closed`。 |
| 租约 Lease | 段被领取后持有：属主 workerId、epoch、令牌 token、到期时间 expiresAt。 |
| 归属令牌 token | 每次（重新）分派时 epoch+1 并签发新 token。**提交资格绑定图块的本次归属**：归属结束（过期、被切、被交还、被关闭）后，旧 token 一律 403，即使同一进程重新领到同一图块。 |
| 已确认区间 | 每个作业一棵合并后的区间集合，持久化。作业完成 ⟺ 区间覆盖原始范围。 |
| 批次 batchId | 客户端幂等键。批次生效后结果落盘；回包丢失后用同一 batchId 重试，原样返回上次结果（`replay: true`），每个结果只计一次。 |

## 快速开始

```bash
# 启动服务（默认 :8641，状态目录 ./data）
npm start

# 另开终端：登记一个作业
curl -X POST localhost:8641/jobs -H 'content-type: application/json' \
     -d '{"start": 1, "end": 1000}'

# 启动若干工作进程（默认循环：领取→计算→分批提交→释放，直到无活可干）
npm run worker -- --server http://127.0.0.1:8641 --worker-id w1
npm run worker -- --server http://127.0.0.1:8641 --worker-id w2

# 查询作业进度 / 单块结果
curl localhost:8641/jobs/<jobId>
curl localhost:8641/jobs/<jobId>/tiles/42
```

工作进程从项目夹具计算每块的期望值，服务端用同一夹具**逐块校验**：值不符的块被拒（`MISMATCH`），不计入确认。

### 夹具 `fixtures/project-fixture.json`

```json
{ "seed": "renderfarm-project-seed-v1", "overrides": { "42": "c0ffee0000000042" } }
```

`expected(tile) = overrides[tile] ?? sha256("<seed>:<tile>")[:16]`。公式化定义使十亿级编号无需逐块数据。

#### 夹具版本（世代）

夹具可以升级，但**已登记的作业永不换版**：

- 每个夹具有不可变版本号：文件里的 `"version"` 字段优先；缺省时由 `seed`+`overrides` 的内容哈希派生（同名文件在任何机器上版本号一致）。
- 建作业时把当前夹具版本盖在作业上（`job.fixtureVersion`），此后该作业的领取、提交、拆分、交还、过期接手，全部沿用所属作业的版本校验。切换夹具的方式就是**用新夹具重启服务**：新作业用新版本，旧作业继续按旧版本查。
- 服务每次启动把本次夹具归档到 `$DATA_DIR/fixtures/<version>.json`。归档份数只随**夹具版本数**增长，与作业数无关；旧版本在重启后仍可校验，旧作业已确认的值照旧可查，重启前未到期的租约仍可提交。
- 工作进程按需持有多个版本：`--fixture` 指向的本地夹具直接登记；领到其它版本的任务时从服务 `GET /fixtures/:version` 拉取一次，之后同一进程再领到同版任务直接复用，不重复下载。
- 工作进程的本地结果缓存按 `(夹具版本, 图块编号)` 隔离：两代夹具下同编号图块各存各的值，互不污染。
- 升级流程：先用原夹具启动服务处理存量 → 换新夹具文件重启 → 新作业自动走新夹具；只有新夹具的 worker 遇到旧作业时会自动拉取旧版本。

`fixtures/project-fixture-v2.json` 是测试用的第二版夹具示例。

## 服务配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PORT` | `8641` | 监听端口 |
| `DATA_DIR` | `./data` | 状态目录（`state.json` 每次变更原子落盘；`fixtures/` 归档历代夹具） |
| `FIXTURE_PATH` | `./fixtures/project-fixture.json` | 项目夹具 |
| `MAX_SEGMENTS` | `64` | **全队列独立领取份数上限**（available+leased 段数；closed 不计） |
| `LEASE_MS` | `30000` | 默认租约时长（毫秒） |
| `MAX_LEASE_MS` | `300000` | 租约时长上限 |
| `SCHEDULER_KEY` | `dev-scheduler-key` | 调度员接口共享密钥（请求头 `x-scheduler-key`） |
| `MAX_BATCH_SIZE` | `2000` | 单批结果数上限 |

## HTTP 接口

### 提交方 / 查询

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/jobs` `{start,end}` | 登记作业 → `201 {job, segment}`；满额 → `409 QUEUE_FULL` |
| `GET` | `/jobs/:id` | 作业状态：`complete`、`confirmedRanges`、各段情况 |
| `GET` | `/jobs/:id/tiles/:tile` | 单块查询：`{confirmed, value?}`（未确认不返回值） |
| `GET` | `/batches/:batchId` | 查询某批次当初确认了哪些结果（重试对账） |
| `GET` | `/stats` `/health` | 队列用量 / 健康检查 |
| `GET` | `/fixtures/current` | 当前夹具版本（`{version, seed, overrideCount}`） |
| `GET` | `/fixtures/:version` | 取某一代夹具全文（worker 按需拉取）；无此版本 → `404 FIXTURE_UNAVAILABLE` |

### 工作进程

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/claims` `{workerId, jobId?, leaseMs?}` | 领取一个段 → `201 {segment, token, todoRanges, takeover, fixtureVersion}`；无活 → `404 NO_WORK`。过期租约在此被**接手**（epoch+1、新 token）。领取不改变份数，满额时照常。`fixtureVersion` 标明该作业绑定的夹具世代 |
| `GET` | `/segments/:id?token=` | 重新查询当前归属范围、待做区间、token 是否仍有效（进程恢复通信后用） |
| `POST` | `/segments/:id/submissions` `{token,batchId,results:[{tile,value}]}` | 分批提交。逐块结果：`confirmed` / `alreadyConfirmed` / `rejected(NOT_COVERED·MISMATCH·INVALID_TILE)`。token 失效 → `403 STALE_TOKEN`；租约过期 → `403 LEASE_EXPIRED`；同 batchId 重试 → 原样回放；同 batchId 不同内容 → `409 BATCH_MISMATCH` |
| `POST` | `/segments/:id/release` `{token}` | 主动交还段（变回 available） |

### 调度员（需 `x-scheduler-key`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/segments/:id/splits` `{fromTile}` | 把**尚未确认的尾段**切出为新的可领取段，原租约继续覆盖保留段。切点已确认时自动推进到首个未确认块；其后无未确认块 → `409 SPLIT_CONFLICT`。满额 → `409 QUEUE_FULL`。提交与拆分按实际生效顺序结算（切后到达的旧范围提交按新覆盖判定 `NOT_COVERED`） |
| `POST` | `/segments/:id/return-to-front` | 把该段剩余工作交还给**仍有效的前段租约**（前段 `end+1 == 本段 start` 且租约未过期），释放一个领取名额。前段无有效租约 → `409 NO_VALID_FRONT`。尾段已确认结果保持有效，即使前段还有缺口 |

## 工作进程用法

```bash
node src/worker.ts --server http://127.0.0.1:8641 --worker-id w1 \
     [--fixture fixtures/project-fixture.json] [--job-id <id>] \
     [--lease-ms 30000] [--batch-size 25] [--steps '<json>' | @file]
```

- 无 `--steps` 时执行默认循环：领取 → 提交全部待做块 → 释放，直到 `NO_WORK`。
- 本地缓存已算出的结果：租约丢失后重新领取，按新归属直接复用缓存重新提交（日志中 `cached=N`）。缓存键含夹具版本，两代夹具的同编号图块各自隔离。
- 每个进程只登记一份本地夹具（`--fixture`）；领到其它世代的任务时自动从服务下载该版本一次，再领到同版任务直接复用（日志标注 `(downloaded)` / `(reused)`）。
- 网络错误会用**同一 batchId** 自动重试（服务端幂等去重）。
- `--steps` 用于脚本化场景（测试即以此驱动）：`claim / submitN / submitAll / computeN / sleep / waitFile / requery / staleSubmit / release / loop`，`submitN` 可带 `expectStatus` 断言拒绝码；`claim` 支持 `jobIdFile`（运行时从文件读作业 id）与 `continueOnNoWork`（无活时继续后续步骤）。

## 持久化与重启

每次状态变更（建作业、领取、提交、拆分、交还、释放）都同步原子写入 `$DATA_DIR/state.json`（临时文件 + rename）。服务重启后从该文件恢复：已确认结果、当前分派、未到期租约全部继续有效（测试 Phase D 验证：重启后 worker 用重启前的 token 继续提交）。历代夹具归档在 `$DATA_DIR/fixtures/`，换夹具重启后旧作业仍按归档的旧版本校验（Phase H 验证）。升级前写出的旧 state 没有 `fixtureVersion` 戳记，首次用新代码启动时会自动盖成当前启动夹具的版本并落盘。

## 测试

```bash
npm test        # 启动本地服务与多个真实工作进程，跑完 8 个阶段 79 项检查（约 5 秒，预算 80 秒）
npm run check   # tsc --noEmit 类型检查（需先 npm install 安装 devDependencies）
```

测试覆盖：慢进程切尾与交还前段租约、结算顺序与已确认切点冲突、租约过期接手与旧 token 拒绝、本地结果复用、批次幂等回放与逐块校验、服务重启恢复、份数上限反馈（满额时新作业/拆分 409，提交/交还/超时接手照常）、十亿编号作业的区间级记录、多进程并发完成作业、**夹具换版重启（Phase H：旧作业按旧夹具校验、新作业按新夹具、重启前未到期租约继续提交、同一默认 worker 混跑两代作业、同编号缓存按版本隔离、夹具只下载一次且归档份数不随作业数增长）**。
