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
| 待做区间页 | 领取/查询返回的待做区间是**有界分页**：每次至多 `TODO_PAGE_RANGES`（默认 256）个待做区间，并附 `todoCursor`（该页之后第一个未确认块）。以 `from=<cursor>` 续取下一页，按区间推进，不会一次吐出全量缺口，也不会重扫已处理区间。 |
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

## 服务配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PORT` | `8641` | 监听端口 |
| `DATA_DIR` | `./data` | 状态目录（`state.json`，每次变更原子落盘） |
| `FIXTURE_PATH` | `./fixtures/project-fixture.json` | 项目夹具 |
| `MAX_SEGMENTS` | `64` | **全队列独立领取份数上限**（available+leased 段数；closed 不计） |
| `LEASE_MS` | `30000` | 默认租约时长（毫秒） |
| `MAX_LEASE_MS` | `300000` | 租约时长上限 |
| `SCHEDULER_KEY` | `dev-scheduler-key` | 调度员接口共享密钥（请求头 `x-scheduler-key`） |
| `MAX_BATCH_SIZE` | `2000` | 单批结果数上限 |
| `TODO_PAGE_RANGES` | `256` | 每次领取/查询返回的待做区间数上限（分页大小） |

## HTTP 接口

### 提交方 / 查询

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/jobs` `{start,end}` | 登记作业 → `201 {job, segment}`；满额 → `409 QUEUE_FULL` |
| `GET` | `/jobs/:id` | 作业状态：`complete`、`confirmedRanges`、各段情况 |
| `GET` | `/jobs/:id/tiles/:tile` | 单块查询：`{confirmed, value?}`（未确认不返回值） |
| `GET` | `/batches/:batchId` | 查询某批次当初确认了哪些结果（重试对账） |
| `GET` | `/stats` `/health` | 队列用量 / 健康检查 |

### 工作进程

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/claims` `{workerId, jobId?, leaseMs?, from?}` | 领取一个段 → `201 {segment, token, todoRanges, todoCursor, todoComplete, takeover}`；无活 → `404 NO_WORK`。`todoRanges` 每次至多 `TODO_PAGE_RANGES` 个待做区间；`todoCursor` 为下一页起点（全部做完则 `null`，`todoComplete=true`）。过期租约在此被**接手**（epoch+1、新 token）。领取不改变份数，满额时照常。 |
| `GET` | `/segments/:id?token=&from=` | 重新查询当前归属范围与**一页**待做区间、token 是否仍有效（进程恢复通信、按 `from` 续取下一页用） |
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
     [--lease-ms 30000] [--batch-size 25] [--max-inflight 4] \
     [--stall-timeout-ms 8000] [--steps '<json>' | @file]
```

- 无 `--steps` 时执行默认循环：领取 → 提交全部待做块 → 释放，直到 `NO_WORK`。
- 待做区间按服务端分页续取（`from=<cursor>`），每页最多 256 个区间；碎片化作业也只按页推进，不会生成全量缺口或重扫已处理区间。
- 每批计算/提交之间最多 `--max-inflight` 批在途（默认 4）。首批卡住时，同一租约下仍会先确认其他区间；在途（已算未确认）工作量始终有固定上限。卡住超过 `--stall-timeout-ms`（默认 8s）的批次会把块重新排回待做，随后照常补做。
- 处理中遇到切尾、交还前段或服务重启：提交返回 `NOT_COVERED` 或一轮收尾后，按**当前归属**从段起点重新分页补齐缺口；未过期租约继续用原 token，已过期则照常被接手。已有确认与批次回执保留，缓存结果直接复用。
- 本地缓存已算出的结果：租约丢失后重新领取，按新归属直接复用缓存重新提交（日志中 `cached=N`）。
- 网络错误会用**同一 batchId** 自动重试（服务端幂等去重）。
- `--steps` 用于脚本化场景（测试即以此驱动）：`claim / submitN / submitAll / computeN / sleep / waitFile / requery / staleSubmit / dropSubmits / release / loop`，`submitN` 可带 `expectStatus` 断言拒绝码；`dropSubmits` 为故障注入，让随后 N 次提交在到达服务前放弃（模拟首批卡住）。

## 持久化与重启

每次状态变更（建作业、领取、提交、拆分、交还、释放）都同步原子写入 `$DATA_DIR/state.json`（临时文件 + rename）。服务重启后从该文件恢复：已确认结果、当前分派、未到期租约全部继续有效（测试 Phase D 验证：重启后 worker 用重启前的 token 继续提交）。

## 测试

```bash
npm test        # 启动本地服务与多个真实工作进程，跑完 11 个阶段 76 项检查（约 11 秒，预算 80 秒）
npm run check   # tsc --noEmit 类型检查（需先 npm install 安装 devDependencies）
```

测试覆盖：慢进程切尾与交还前段租约、结算顺序与已确认切点冲突、租约过期接手与旧 token 拒绝、本地结果复用、批次幂等回放与逐块校验、服务重启恢复、份数上限反馈（满额时新作业/拆分 409，提交/交还/超时接手照常）、十亿编号作业的区间级记录、多进程并发完成作业、**碎片化确认的分页待做（页上限/游标推进/不重扫）**、**首批卡住时同租约后续批次照常确认且在途有上限**、**切尾/交还/接手/重启交错的按当前归属补齐与回执保留**。
