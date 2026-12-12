# RustFlux 中文手册

[English](README.md) · **简体中文** · [英文运维指南](docs/operations.md) · [版本发布](https://github.com/SamuelSupe/RustFlux/releases)

RustFlux 接收 HTTP 批量数据，将 WAL 写入 S3 兼容对象存储。原始投递和 DataFusion SQL 计算分别消费同一份 WAL。控制面可使用 PostgreSQL，或使用内置自研的原生 Raft 协调服务。

## RustFlux v0.5.1

[v0.5.1](https://github.com/SamuelSupe/RustFlux/releases/tag/v0.5.1) 修复了原生 WAL 恢复时误截断有效记录、Raft 从节点遇到高压缩率日志时无法追平、休眠恢复后同一窗口被拆分等问题。PostgreSQL 使用分片队列摘要加快积压查询，Worker 可并发读取同一窗口的多个输入。

从 v0.5.0 升级时可继续使用原 PostgreSQL 数据库或原生 v2 元数据目录。**迁移已休眠的流之前**，如果窗口尚未关闭时改过原始通路，请先在升级后的源端[重新生成最终休眠清单](#刷新旧版休眠清单)。[升级步骤](docs/operations.md#upgrading-from-v050-to-v051)

## 在 OrbStack 中运行

从仓库根目录执行以下命令。项目固定使用 Rust 1.100.1。准备一个专用 UTF-8 PostgreSQL 数据库，以及一个支持条件 PUT、强一致读写和 Range GET 的 S3 兼容 Bucket。每套部署独占数据库和对象根前缀。

```sh
export RUSTFLUX_POSTGRES_URL='postgresql://rustflux@127.0.0.1/rustflux?sslmode=disable'
export RUSTFLUX_PG_ALLOW_STANDALONE=1  # 本机单库开发
export RUSTFLUX_S3_BUCKET=rustflux
export RUSTFLUX_S3_ROOT=dev
export RUSTFLUX_S3_ENDPOINT=http://127.0.0.1:9000
export AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID='<access-key>'
export AWS_SECRET_ACCESS_KEY='<secret-key>'
export RUSTFLUX_TOKEN="$(openssl rand -hex 24)"
export RUSTFLUX_ADMIN_TOKEN="$(openssl rand -hex 24)"
export RUSTFLUX_INTERNAL_TOKEN="$(openssl rand -hex 24)"
cargo run --release --locked -- all
```

在另一个终端使用相同的接入和管理令牌。下面的配置在四个虚拟分片上执行逐批 SQL，对计算通路输出 NDJSON。

```sh
curl --fail-with-body -X PUT http://127.0.0.1:8080/v1/pipelines/logs \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @examples/logs.json

printf '{"value":7}\n{"value":11}\n' | curl --fail-with-body \
  -H "Authorization: Bearer $RUSTFLUX_TOKEN" \
  -H 'Content-Type: application/x-ndjson' \
  -H 'X-Partition-Key: service-a' \
  -H 'X-Idempotency-Key: demo-001' \
  --data-binary @- http://127.0.0.1:8080/v1/streams/logs/ingest

curl --fail-with-body \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" \
  http://127.0.0.1:8080/v1/streams/logs/status
```

结果分别写入 S3 根前缀下的 `sink/raw/logs/` 和 `sink/aggregates/logs/`。本地直连用 h2c 或 HTTP/1.1，公网部署由网关终止 TLS 并对外提供 HTTP/2。

## 原生 Raft 协调服务

`all` 模式在配置了 `RUSTFLUX_POSTGRES_URL` 时继续使用 PostgreSQL。未配置数据库时，`all` 默认将元数据写入本地 `.rustflux/meta`，可用 `RUSTFLUX_META_DIR` 指定目录。以显式的 `RUSTFLUX_META_BACKEND=native` 运行新实例时，请使用独立的 v2 元数据目录和 S3 根前缀。仅在本地临时验证时使用 `RUSTFLUX_STORAGE=memory`，该模式的对象和元数据随进程重启清空。

原生协调服务使用 v2 CRC32C 分段 WAL、后台两阶段 Zstd 快照、流水线复制和断点续传快照。可启用 Follower 线性一致读（`RUSTFLUX_META_FOLLOWER_READS=1`），通过 `TimeoutNow` 交接领导权，并逐个添加、提升、降级或移除成员。节点间支持 mTLS（`RUSTFLUX_INTERNAL_TLS_*`）与内部令牌轮换（`RUSTFLUX_INTERNAL_TOKEN_PREVIOUS`）。使用 `/console/cluster` 查看和维护集群，使用 `rustflux meta inspect|verify|force-new-cluster` 离线诊断和恢复。单独运行一个原生 `control` 副本需设置 `RUSTFLUX_META_SINGLE_NODE=1`。参见[原生协调运维指南](docs/operations.md#native-coordination)。

原生 Raft 追赶按未压缩的编码大小组包，每次以 8 MiB 为目标，单条合法的大记录可单独发送。日志尾部缓存同时限制为 4,096 条和约 64 MiB 编码数据。启动时只有在剩余日志和快照覆盖已记录的提交及快照位置时，才允许裁掉未写完的末尾。遇到帧校验失败、有效日志断档或异常长度覆盖后续有效帧时，先保留原盘，停机运行 `rustflux meta verify --dir <path>`，再通过健康多数派或备份恢复。

原生 v0.3 或 v0.4 部署升级时，先在旧版本生成最终休眠清单，再恢复到新版本的空元数据目录。PostgreSQL 部署可继续使用原数据库。参见[原生元数据升级说明](docs/operations.md#upgrading-native-v1-metadata-to-v2)。

## PostgreSQL 提交与故障切换

每个部署使用独立数据库，运行角色需要在其专用 schema 内创建与更新表、索引和序列。初次启动会在事务内初始化。生产连接使用 `sslmode=require` 和受信任的系统 CA，指向可写主库入口，也可使用 libpq 格式的多主机连接配置。数据库凭据只交给控制服务。后台维护通过会话级 advisory lock 选主，控制面应直连 PG 或使用保留会话的代理。

写入先登记上传意向，接着向对象存储条件 PUT，最后在 PG 事务内分配连续的流内序列并提交 WAL 引用、回执和待消费记录。相同流的写入按提交顺序排列。一个 WAL 内的多个流及中继涉及的源流在同一事务内按固定顺序加锁。数据库序列单独发放租约与检查点的代号，允许跳号。主库时钟回退时，领取、续租、提交和准入都以已提交的逻辑时间为下限。

服务要求 `fsync=on`，每个写事务使用同步提交。生产需在主库配置同步备库、隔离旧主，并由 HA 管理器提升已持久化全部确认事务的副本。同步副本不可用时提交会等待。单库开发开关允许只等待本地主库落盘。数据库的同步复制、选主与备份由部署方提供。每个控制副本默认使用最多 32 个数据库连接，可通过 `RUSTFLUX_PG_MAX_CONNS` 调整，实际范围为 4–128。

批次、窗口、去重回执分行存储，每次只写发生变化的行。状态查询、Worker 续租和指标读取跳过流的幂等回执。PG 在批次变更的同一事务内记录每个分片的待处理批次数、双路字节数和队首序列，状态、概览和指标直接读取这些摘要。升级前已有积压且缺少摘要的流仍按原方式读取批次，直到一次写事务能看到完整队列。原样保存现有 Pipeline 或等积压排空即可完成切换。PG 在同一事务内维护每流回执数和到期索引。组提交在流锁内按完整主键逐项读取本组的幂等回执和中继源批次，避免新库统计信息不足时扫描全部流记录。接近 262,144 键上限时，按到期顺序补读本组可能需要替换的回执，并多取一个到期时间。每个批次仍按组内顺序检查重放、冲突和可用名额。满额准入使用同一计数及到期索引。流内分配和组提交可以与无关流并行。对象负载和窗口暂存数据保存在 RustFS/S3。

Worker 按通路读取有积压、租约或待计算窗口的候选流。确认投递时，控制面读取源流的运行状态以及本次租约可能释放的 WAL 引用。流间中继还会读取原批次指定的目标流，在同一事务更新目标回执的到期时间。定时调度和检查点屏障分别读取对应的候选流。普通检查点和清单发布跳过流的历史回执，最终休眠检查点才装载回执以生成恢复清单。处理时间窗口到期后，计算 Worker 可以直接领取。最终清单只保存未过期的幂等回执。

领取任务时锁定有积压或可重放租约的候选流。投递确认锁定对应的流及关联对象。这些操作与接入共享目录锁，候选集变化、对象锁冲突或跨流中继确认时改用独占目录锁。PG 后台 GC 按到期索引分页回收，每页读取到期的幂等键、上传意向和组回执各最多 1,024 个。组回执总数分散在 256 个计数桶内，超过 16,384 个时，每页还可按最早到期顺序裁减最多 1,024 个。每个事务最多扫描 512 个待删对象，游标越过被引用的键，后续页重新取得事务锁。对象存储的孤儿扫描按候选键反查 WAL、窗口、清单和隔离引用。旧控制副本留下待更新的引用索引时，扫描保留候选对象，待 GC 修复索引后再判断。对象存储确认删除后，控制面按对象键记录结果。

已有 PG 目录首次升级时，控制面持有独占目录锁，在同一事务内回填到期时间、回执数和对象引用。大目录应为这次迁移预留写入等待时间、磁盘和复制 WAL 空间。后续启动复用索引。以下三个基础索引可提前在事务外在线创建。

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS rustflux_entity_clock_idx
    ON rustflux_catalog_v1 (length(body) DESC, body DESC)
    WHERE field = 'time' AND kind IN (1, 2);
CREATE INDEX CONCURRENTLY IF NOT EXISTS rustflux_stream_receipts_idx
    ON rustflux_catalog_v1 (owner) WHERE kind = 1 AND field LIKE 'd:%';
CREATE INDEX CONCURRENTLY IF NOT EXISTS rustflux_stream_operations_idx
    ON rustflux_catalog_v1 (owner) WHERE kind = 1 AND field NOT LIKE 'd:%';
```

### 从旧 OpenRaft 部署切换

旧版源码保留在 Git 标签 `archive/openraft-final`。已有部署通过各作业的最终休眠清单导入全新 PostgreSQL 数据库。旧节点的本地数据库和 Raft 快照仅供旧版恢复。清单保留流与窗口的恢复状态。速率采样、历史扩缩容代号等运行指标在新控制面重新开始统计。

1. 暂停外部写入和配置变更，保持旧控制面及 Worker 运行。为需要迁移的作业启用 `idle_suspend_ms`，等待内部转发和双路积压排空。对每个流确认状态为 `suspended`、两路游标等于高水位、WAL 积压为零，且发布清单的 epoch 与休眠 epoch 相同。记录各流的 epoch、SHA-256、游标及尚未到期的幂等回执。
2. 停止旧部署，保留旧控制数据及 RustFS 前缀的一致备份。使用旧 Kubernetes 示例的部署须先停用自动伸缩，将旧 StatefulSet 和数据面缩至零，保留 PVC，并用新版 Service 替换旧的同名 headless Service。保持生产流量关闭，在相同对象命名空间使用空 PG 数据库启动新版 control 和 ingest，设置 `RUSTFLUX_RESTORE_MODE=1`。按流向先恢复目标流，再恢复源流。逐流向 `POST /v1/streams/{id}/restore` 提交对应的 `epoch` 与 `sha256`。导入中断可用原参数重试。
3. 核对所有流的高水位、双路游标、watermark、窗口状态和保留的回执，再以正常模式启动服务、恢复生产流量。新旧控制面必须互斥使用同一前缀。切换前的备份只覆盖旧切点，新版接收写入后直接回到旧切点会漏掉这些写入。

## 接口和一致性

| 接口 | 契约 |
| --- | --- |
| `GET /v1/overview` | 返回版本、恢复模式状态、元数据后端（PG 或 Native 共识与每节点复制详情）、双路及 Warm Pool 槽位需求与全部 Stream 状态。 |
| `GET /v1/cluster` | 返回控制面集群拓扑、法定人数健康度、每节点复制滞后、租约剩余时间及本地元数据盘占用。 |
| `POST /v1/cluster/transfer-leader` | （Native）通过 Raft `TimeoutNow` 将 Leader 平滑转移给指定或最优 Voter 节点。 |
| `POST /v1/cluster/snapshot` | （Native）触发后台快照与本地 WAL 压缩。 |
| `POST /v1/cluster/members` | （Native）提交单节点成员变更（`add_learner`、`promote_voter`、`demote_learner`、`remove_node`、`update_peer_url`）。 |
| `GET /v1/streams` | 列出集群内全部 Stream 的实时状态摘要。 |
| `GET /v1/pipelines/{id}` | 读取指定 Stream 当前生效的 Pipeline 配置与修订号。 |
| `POST /v1/pipelines/{id}/validate` | 无副作用校验 Pipeline 结构、Sink 安全规则、Arrow Schema 与 SQL / DQL 编译（返回生成的 `compiled_sql`）。 |
| `PUT /v1/pipelines/{id}` | 以同名 Stream 为入口。虚拟分片数为 1–1024，创建后固定。可独立关闭一个通路。配置更新应用于新批次，已接收批次和窗口使用原有配置。 |
| `POST /v1/streams/{id}/ingest` | 接收 Arrow IPC Stream、NDJSON 或 [Protobuf Batch](proto/ingest.proto)，支持 Zstd、LZ4 Frame 和未压缩请求。压缩前后均限制在 16 MiB，每批最多 100,000 条记录。Arrow 使用外层 `Content-Encoding` 压缩。 |
| `GET /v1/streams/{id}/status` | 返回已提交序列上界、双路确认游标和积压、投递失败、窗口到期与最近唤醒时间、并行度和最新计算 Manifest 引用。 |
| `POST /v1/pipelines/{id}/rescale` | 接收 `{"parallelism":2}` 并返回已登记的目标配置。有在途计算时，状态接口会显示 `rescaling`，可用 `compute_parallelism` 查看当前生效值。 |
| `POST /v1/streams/{id}/compute-failures/{shard}/{failure_id}` | 用管理令牌重试或隔离指定失败项，操作确认后返回 `204`。 |
| `POST /v1/streams/{id}/delivery-failures/{lane}/{shard}/{failure_id}/reroute` | 用管理令牌改变指定积压的投递目标，返回 `200` 和 `rerouted` 数量。 |
| `GET /v1/streams/{id}/quarantine` | 用管理令牌列出指定 Stream 的全部隔离计算输入。 |
| `GET /v1/streams/{id}/quarantine/{failure_id}` | 用管理令牌读取该项的失败原因、隔离时间和保留的 S3 输入引用。 |
| `POST /v1/streams/{id}/watermark` | 用管理令牌提交 `{"event_time_ms":1000}`，单调推进 Stream 的事件时间前沿。 |
| `POST /v1/streams/{id}/restore` | 在恢复模式下，从指定的最终休眠清单导入作业。请求携带清单的 `epoch` 和 `sha256`。 |

- `202 Accepted` 表示对象 PUT 成功且批次元数据已通过控制面提交。流内序列从 1 开始，依据提交顺序分配，`seq_end` 为含尾端的记录序列。使用 `X-Partition-Key` 固定分片，分片内按提交顺序消费。
- 幂等键由控制面按 Stream 保存一小时，重放原回执不会延长有效期。每个 Stream 最多保留 262,144 个幂等键。满额时，新键返回 `429` 并附带 `Retry-After: 1`，已有键仍可重放或返回冲突。回执到期腾出名额后即可写入。未提供幂等键的请求不占用名额。升级已有控制面时，如果可能触及此上限，先暂停写入，待全部控制副本升级后恢复，以确保各节点采用同一准入规则。相同请求可跨进程、跨主库切换 重试并取得相同回执。相同键对应不同解压后载荷、媒体类型、分片键或 schema 版本时返回 `409`。`X-Schema-Version` 是转发标签，计算 schema 根据提交时的配置版本决定。
- `429` 表示接入处理或待提交队列容量已满，或达到每流 WAL 积压和单窗口限额。`Retry-After: 1` 单位为秒。接入为读取、解压和解析保留并发额度，客户端断开时额度随后台处理结束释放。每个接入副本为解压后请求体预留 64 MiB 共享预算，按 KiB 向上取整。校验、排队、上传、等待提交和配置变更重试期间，同一份请求体只计一次，最后一个引用释放时归还额度。收包、解压临时空间和编码后的 WAL 另占内存。网络中断和 `503` 时使用原幂等键重试。`413` 表示请求超出体积限制。
- 接入获得上传槽位后，最多再等 200 毫秒收集同组请求。达到 64 个请求或累计输入达到 8 MiB 时，立即封装 WAL。孤立请求的空闲截止时间为 20 毫秒。相邻请求在 70 毫秒内到达时改用 70 毫秒的空闲截止时间。若任一流的分片已积累 16 个请求，该组继续收集，直到达到容量或 200 毫秒上限。对象写入和控制面提交所用的时间另计。每个接入副本默认并发执行 16 组 WAL 上传，可通过 `RUSTFLUX_INGEST_UPLOADS` 调整，实际范围为 1–64。
- WAL 对象包含跨流混排的独立 Zstd 帧、SHA-256 摘要和尾部索引。计算和原始通路只做各自需要的 Range GET。包含多个流或分片的对象在所有引用均被确认后删除。接入预先登记上传意向，失效且未提交的上传由 GC 回收。Bucket 生命周期规则需保留未消费的 WAL、当前检查点及隔离输入引用的对象。
- 控制面分别维护双路待处理序列和字节计数，状态查询和计算领取可跳过只在原始通路积压的批次。Worker 重试相同领取令牌时直接定位当前租约。上传意向、组提交回执和幂等记录按到期时间分批回收。持有 PostgreSQL 会话锁的控制副本负责后台对象回收。数据库连接断开后其他控制副本可接管。
- 同分片的小批次可以共用一次租约和一次控制面确认。Worker 按原顺序逐批投递，每组上限为 16 批、未压缩输入合计 1 MiB，单个大批次仍可独立执行。同一 WAL 中物理相邻的帧可合并 Range GET，逐帧校验。窗口任务最多并发读取 8 个独立范围，按输入顺序交给计算阶段。原始通路要求目标一致，计算通路还要求计算计划和投递配置一致。窗口输入暂存和增量状态更新可在同一租约内成组执行。增量更新逐批检查状态预算。窗口关闭计算和原始通路的 Stream 中继按单项领取。
- 无状态 SQL 在同一租约内复用 DataFusion 会话。每批重新注册自己的输入和阶段视图、重新规划并执行 SQL。成功后释放输入和视图，再向目标投递。查询失败会丢弃本次会话。
- Worker 确认已成功的连续前缀，并在首个失败批次记录原因。运行超过一秒后，Worker 在当前批次结束时交回租约，余下批次可重新领取。Worker 退出时，尚未提交的前缀可能重新投递，保留原输出键，HTTP 计算结果复用已暂存的 outbox 字节。过期租约的迟到确认会被拒绝。
- 接入逐批验证 Arrow 与带 Schema 的 JSON/Protobuf 数据。计算 Worker 读取已提交批次时再构建执行所需的列式输入。
- HTTP Sink 接收原媒体类型或计算结果，并获得稳定的 `Idempotency-Key` 和流、分片信息。原始/微批还带批次序列，窗口带起止时间。计算结果在首次投递前写入临时 S3 outbox，重试发送同一组字节。2xx 应表示已持久化接收，接收端需要持久化去重以实现单次可见结果。对象 Sink 以稳定键做条件 PUT，重试复用同一个结果对象。
- 配置 `{"type":"inbox","name":"results"}` 可使用 RustFlux 的持久 HTTP 接收端。Worker 通过 `RUSTFLUX_INGEST_URL` 发送带内部令牌的 HTTP 请求。接收端在 S3 的 `inbox/results/<sha256(Idempotency-Key)>` 条件写入结果，持久化后返回 `204`。同键同内容重发复用结果，同键异内容返回 `409`。单次可见交付的边界是该接收端保存的对象。
- `compute.schema` 接收 Arrow `Schema` 的 JSON 序列化形式。`compute.window_ms` 开启按提交时间划分的分片内滚动窗口，范围 100 ms 至 24 h。窗口到期且所有输入已进入检查点后，SQL 在完整窗口上运行。每个窗口分片最多保留 32 MiB 原始输入、100,000 条记录和 512 个批次，计算输出最多 16 MiB。
- 同组窗口输入可共享一个 S3 检查点对象，按各自偏移读取。重试遇到已有对象时校验所需帧的完整字节，不同长度的租约可回退到逐批暂存。窗口数据先写入 S3 检查点对象，计算游标和检查点引用随后在同一个数据库事务中推进。计算游标追平表示 WAL 已安全消费，未关闭窗口由 `open_windows` 和 `next_fire_ts` 跟踪。窗口关闭资格和租约均通过控制面确认。

## 计算失败恢复

`GET /v1/streams/{id}/status` 的 `compute_failures` 按分片返回当前失败的 `id`、目标批次起始序列或窗口键、`reason` 和 Unix 毫秒时间 `failed_at`。查询执行失败会暂停相应计算分片，并标记 `requires_action: true`。资源不足、存储与投递错误继续自动重试，状态也会显示最近失败原因。

- **修正后重试**。先用 `PUT /v1/pipelines/{id}` 保存修正后的 SQL，再对失败项提交 `{"action":"retry","revision":2}`，其中 `revision` 使用更新返回的值。恢复沿用原输入、分片、回执和计算目标。输入 Schema、窗口、聚合模式和 Sink 必须兼容。增量重试须沿用已有状态 Schema 和聚合语义。关闭已有增量状态的窗口时，可修正最终 SQL。
- **隔离并继续**。提交 `{"action":"isolate"}` 后，控制面保留指定批次的原 WAL 对象及帧索引，或保留失败窗口的暂存输入和已提交增量状态，然后解除计算分片的阻塞。计算游标包含已隔离的批次，原始游标仍按原始目标的确认独立推进。`isolated_compute_count` 显示累计隔离数。两路确认后，对象回收会保留隔离引用，混排 WAL 中同一对象的其他帧也会随之保留。隔离数据可按 `failure_id` 查询，其保留期不受引擎常规 GC 影响。

恢复操作针对状态返回的失败 ID。已确认的隔离和该分片最近一次重试可用原参数重发。若失败项已变更或当前配置版本不匹配，提交会返回 `409`。

## 投递失败与积压改投

`status.delivery_failures` 显示每个分片、每条通路最近一次尚未解除的投递失败。记录包含 `id`、`lane`（`raw` 或 `compute`）、`shard`、`target`（如 `{"Batch":101}` 或 `{"Window":"…"}`）、Unix 毫秒 `failed_at`、`reason` 和 `reroutable`。原始数据读取等投递前错误显示为 `preparing`。向目标发送时发生的错误显示为 `sending`，收到 HTTP 响应时还会记录失败状态码 `http_status`。同一目标在同一阶段连续失败时沿用该 ID。

旧目标退役时，先通过 `PUT /v1/pipelines/{id}` 为新写入更新目标。对仍在积压中的旧投递，从 `delivery_failures` 取 `lane`、`shard` 和 `id` 提交改投。以下请求适用于失败批次起始序列落在 101–150 范围的情况，两端均包含。

```json
{
  "scope": {"type":"batches","seq_start":101,"seq_end":150},
  "sink": {"type":"http","url":"https://receiver.example/ingest"},
  "accept_duplicate_risk": true
}
```

同一分片、同一通路、当前目标与失败项相同且仍待投递的完整批次会被改投。用原接入回执的 `seq_start` 和 `seq_end` 确定边界。计算窗口需使用 `{"type":"window","key":"…"}` 并填写状态中的完整窗口键。改投适用于 HTTP、Inbox 和对象目标。计算通路要求原始配置使用 HTTP 或 Inbox，以便从 outbox 复用已生成的结果。内部 Stream 路由和原生对象计算投递的失败仍可在状态中诊断。

改投确认表示控制面已提交目标变更，Worker 收到新目标确认后才推进该通路的确认进度。操作保留原接入回执、投递 ID 和数据字节。选中项存在有效的投递租约时返回 `409`，可待该次尝试结束后用原参数重试。每个分片每条通路保留最近一次成功改投的回执。旧目标可能已经接收但确认丢失，此时两个不同的目标都可能看到同一投递，跨目标去重需要接收端共享去重状态。

## 实时 DQL

在 `PUT /v1/pipelines/{id}` 中可用 `compute.dql` 配置计算，与 `compute.sql` 二选一。数据源 `L::<流名>` 必须与当前 Pipeline 同名，带标点的标识符使用反引号。支持字段投影、独立的 `*`、别名、字面量比较、`AND`、`OR`、`NOT`、括号和逗号连接的条件。支持按字段 `BY` 分组，以及 `count(*)`、`count(field)`、`sum`、`avg`、`min`、`max`。省略在投影中的分组字段会补到输出。查询限 16 KiB 和 512 个非空白词法单元。过滤条件中的括号与一元 `NOT` 最多嵌套 64 层。

接入端用已声明的 Arrow Schema 校验 DQL。数值字段使用数字字面量，文本字段使用带引号的字符串。整数和定点数比较采用精确十进制，组合精度最多 76 位。浮点比较使用双精度。超出精度或范围时返回 `400`。配置响应返回生效的 `compute.sql` 和修订号。原始 DQL 文本可保留在配置文件中。已接收的批次和窗口按接收时关联的配置执行。使用 `window_ms` 和 `event_time` 配置窗口，未设置 `window_ms` 时按批执行。历史时间表达式、`SHIFT`、`p99`、命名输入、SQL 阶段与增量聚合超出当前 DQL 子集，提交时返回 `400`。

从仓库根目录执行以下示例，复用快速开始中的令牌和服务。该 Pipeline 使用一分钟事件时间窗口，对 5xx 请求按服务聚合。

```sh
curl --fail-with-body -X PUT http://127.0.0.1:8080/v1/pipelines/dql_logs \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' --data-binary @examples/logs-dql.json

printf '{"service":"api","status":503,"latency_ms":20}\n{"service":"api","status":500,"latency_ms":40}\n{"service":"api","status":200,"latency_ms":70}\n' |
  curl --fail-with-body http://127.0.0.1:8080/v1/streams/dql_logs/ingest \
    -H "Authorization: Bearer $RUSTFLUX_TOKEN" -H 'Content-Type: application/x-ndjson' \
    -H 'X-Event-Time-Ms: 65000' -H 'X-Idempotency-Key: dql-demo-001' --data-binary @-

curl --fail-with-body http://127.0.0.1:8080/v1/streams/dql_logs/watermark \
  -H "Authorization: Bearer $RUSTFLUX_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_time_ms":120000}'
```

原始通路保留三条记录。窗口关闭后，计算结果写到对象命名空间下的 `sink/aggregates/dql_logs/`，内容等同于 `{"errors":2,"avg_ms":30.0,"service":"api"}`。[示例配置](examples/logs-dql.json)

## SQL 阶段和增量状态

`compute.stages` 按顺序注册只读 SQL 视图，每个阶段可以引用 `input`、已注册的输入和前面的阶段。最多配置 16 个阶段。普通窗口在关闭时执行整个 SQL 计划。

```json
{
  "stages": [{"name":"positive","sql":"SELECT * FROM input WHERE value > 0"}],
  "incremental": {
    "partial_sql": "SELECT count(*) AS events, sum(value) AS total FROM positive",
    "merge_sql": "SELECT sum(events) AS events, sum(total) AS total FROM input"
  },
  "sql": "SELECT events, total FROM input"
}
```

将以上字段合并到带 `window_ms` 的单输入 `compute` 配置。同一租约内可合并读取输入、只写一次最终检查点。每批仍独立执行 `partial_sql` 和状态合并，并分别检查状态预算。随后 `merge_sql` 的 `input` 包含前一代状态和本批结果，两个查询需要产出相同列名和类型。最终 `sql` 的 `input` 是合并后的增量状态。平均值等聚合可保留计数与总和，在最终 SQL 中计算。

增量状态以不可变 Arrow IPC 对象写入 S3 的 `aggregate/` 命名空间。编码按 1 MiB 缓冲块写入单个对象，读取按块校验完整字节流后解码。Pipeline 的 `max_state_bytes` 控制每代检查点大小，默认 16 MiB，可配置范围 1–64 MiB。合并阶段可保留相当于该预算 4 倍的上一代和本批中间 Arrow 缓冲，共享缓冲只计一次。

每次计算尝试使用独立的租约代号命名状态对象。控制面在同一事务内校验租约和上一代状态引用，再提交新对象键、摘要及计算游标。

超过检查点或合并缓冲上限时，控制面持久化暂停原因。状态接口的 `compute_blocked` 返回分片、受影响的起始序列、阶段和观测字节数。受影响分片保留未处理的 WAL 与上一代状态，原始通路和其他分片继续运行。用原 Pipeline 配置重新执行 `PUT` 并提高 `max_state_bytes`，即可重试已经接收的批次。仅调整预算时保留当前 Pipeline 版本和窗口。

新一代提交后，上一代对象进入回收队列。窗口输出确认后，最终状态也按对象键回收。控制面定期分页扫描引擎的临时对象前缀，对照控制面的上传意向、待消费批次、窗口、租约和 Manifest 引用，清理迟到写入的 WAL、暂存输入、outbox 和检查点对象。新部署应使用独立的数据库和 S3 根前缀。

### 统一 Checkpoint Barrier

产生新计算状态或输入的 Stream 约每 5 秒在数据库事务中生成一次 Checkpoint Barrier。每个微批的 SQL DAG 只在计算租约完成时提交状态。Barrier 在同一个提交点记录所有分片已提交的状态、精确的 `compute_cursor`、未关闭窗口的 `next_fire_ts` 和尚未确认的 WAL 输入。在途微批通过其原始 WAL 引用进入清单，接入和双路消费可继续。

待办批次和窗口在 PostgreSQL 中按流、分片和键存储，重复计算计划以每流计划表引用。配置变更后，已接收的输入继续使用接收时的版本。

数据库主机及其物理副本负责控制元数据恢复。RustFlux 控制服务重启后从数据库读取；对象存储中的窗口状态、输入 WAL 和 Outbox 按已提交引用继续使用。

新生成的 S3 Manifest 使用 v2 JSON。顶层 `plans` 按内容保存计算计划，待处理输入、窗口和已隔离窗口用整数索引引用各自的计划。Rust 调用方使用 `control_plane::Manifest::decode` 读取 v1 和 v2。v1 内联计划和已发布对象的摘要仍有效。

后台维护副本通过条件 PUT 发布不可变的 `manifests/{stream}/{epoch}.json`。成功后用对应 epoch 和 SHA-256 摘要确认发布，状态接口的 `checkpoint` 返回最新清单引用。控制面重启后可重试同一 epoch，并校验已经写入的对象。确认内容冲突时，控制面退役对应的待发布 epoch，继续保留上一份已发布清单，并为新清单分配新 epoch。待发布和当前清单引用的对象会保留，旧清单及已无引用的状态随新清单确认后回收。读取清单时遇到新旧 epoch 切换可重新查询状态接口。

Worker 接管时用 PostgreSQL 中最新已确认的游标、WAL 引用和 S3 状态接续，保留清单发布之后已提交的进度。PostgreSQL 元数据仍是恢复的一部分。对象 Sink 以稳定键做条件写入，HTTP Sink 重试复用同一幂等键和 outbox 字节，并由接收端持久化去重。

窗口也可以用 `compute.inputs` 声明最多 8 个附加输入，值为对应的 Arrow Schema。每个输入都写入同一 Stream 的接入端点，通过 `X-Input-Source` 选表，省略时使用 `input`。SQL 可在同一分片的窗口中执行 `FROM input JOIN labels ON input.id = labels.id`。多分片时，相关记录需选择相同的 `X-Partition-Key`，各输入需在同一处理时间窗口内提交。多输入模式保留完整窗口，源名称随原始 HTTP 数据转发。

独立源 Stream 也可以将原始通路配置为 `"raw": {"type":"stream","stream":"join","input":"labels"}`。先配置目标窗口，再配置源路由。源接入必须提供 `X-Partition-Key`，并按目标输入的 Arrow Schema 校验载荷。原始 Worker 通过 `RUSTFLUX_INGEST_URL` 向目标发送原始载荷和分片键。目标的持久化 `202` 才能推进源游标，内部幂等记录会保留至源确认。修改配置时，控制面会检查当前路由和未确认批次中的旧路由。旧路由还可能形成环或仍使用某个目标输入 Schema 时，相关修改返回 `409`，直至源批次确认。目标按自身提交批次的时间划窗。

开启 `compute.global_window: true` 后，原始分发和输入检查点仍分片处理，窗口关闭时汇集所有分片的输入执行 SQL。命名输入可以写入不同分片后按字段 Join。一个全局窗口共享 32 MiB、100,000 行及 512 批次的限制，由一个计算租约执行。该模式适用于有界窗口和命名输入，增量聚合继续使用分片内窗口。

开启 `compute.event_time: true` 后，写入通过 `X-Event-Time-Ms` 声明整批数据的 Unix 毫秒事件时间。多个来源直接写入同一 Stream，由上游根据所有分片与输入已交付的进度提交 watermark。作业在 watermark 达到窗口结束时间且窗口输入已检查点化时计算结果。低于已提交 watermark 的新数据返回 `409`，此前成功请求仍可用原幂等键重试。状态中的 `event_watermark_ms` 与 `next_fire_ts` 分别记录事件时间前沿和墙钟定时器。事件时间目标接收直接写入。

所有窗口共享作业级预算。Pipeline 可用 `"window_budget":{"max_open_windows":1024,"max_input_bytes":268435456}` 调整默认额度。它按整个作业尚未关闭的窗口数和这些窗口已接收的未压缩输入字节计费。批次进入检查点后仍占用额度，窗口结果确认或输入被隔离时释放。每窗口的输入与增量状态上限照常执行。新写入超出作业预算会返回 `429` 和 `Retry-After`，现有数据和游标保持完整。更新预算时会保留已有窗口和配置版本。

`GET /v1/streams/{id}/status` 的 `window_budget` 和 `window_usage` 显示限额、输入字节、等待 watermark 的窗口数、最长等待时间和预算拒绝计数。较早的检查点可能缺少旧窗口的首次接收时间，这些窗口仍计入数量和字节。可将 [窗口告警规则](deploy/window-alerts.yaml) 加入 Prometheus 的 `rule_files`。默认告警条件如下。

| 告警 | PromQL 条件示例 |
| --- | --- |
| 作业窗口额度接近上限 | `rustflux_window_budget_utilization >= 0.8` 持续 5 分钟 |
| 事件时间窗口长时间未就绪 | `rustflux_window_watermark_wait_seconds > 300` |
| 窗口预算已造成写入反压 | `increase(rustflux_window_budget_rejected_batches_total[5m]) > 0` |

## 拆分部署与自动伸缩

生产部署分别运行 `control`、`ingest`、`raw` 和 `compute`。可另行部署 [console](deploy/console.yaml) 作为私有管理入口。升级时先更新 `control` 副本，再部署控制台。`all` 模式默认挂载 `/console/`，可用 `RUSTFLUX_CONSOLE=0` 关闭。独立 `ingest` 可用 `RUSTFLUX_CONSOLE=1` 启用控制台。

从源码构建内嵌控制台时，先用 Node.js 24 执行 `(cd console && npm ci && npm run build)`，再编译 `rustflux`。Dockerfile 会自动构建并嵌入前端产物。只编译后端时可以省去前端构建，后续生成 `console/dist` 后 Cargo 会自动检测。打开 `/console/` 后用 `RUSTFLUX_ADMIN_TOKEN` 登录，可查看流与游标、校验 SQL 或 DQL、保存 Pipeline 以及处理故障。以 DQL 配置的 Pipeline 会显示实际保存的 SQL，原始 DQL 应保存在配置文件中。跨域配置和清单恢复见[控制台运维说明](docs/operations.md#management-console)。

`GET /v1/overview` 在单个 API 副本内合并普通并发查询，成功快照最多复用 200 毫秒。在该副本保存 Pipeline 会使缓存和此前尚未完成的刷新失效。使用 `Cache-Control: no-cache` 可主动刷新。响应包含集群时钟，配置不变时也可能产生新的 ETag。

只有控制服务和本地整合模式 `all` 读取 `RUSTFLUX_POSTGRES_URL`。其他进程使用 `RUSTFLUX_CONTROL_URLS` 访问控制服务，多个地址以逗号分隔。每个控制副本都可以处理业务请求。定时器、Manifest 发布和垃圾回收通过专用 PG 会话锁选出一个执行者。

使用 `kubectl apply -k deploy` 部署两个无盘 PostgreSQL 控制副本、两个接入副本和双路 Worker。控制副本的 `/readyz` 检查数据库连接与持久化配置，`/healthz` 返回进程存活状态。将示例镜像 `rustflux:0.5.1` 替换为自行构建的镜像地址或摘要，并在命名空间预置下列 Secret。

| Secret | 键 |
| --- | --- |
| `rustflux-storage` | `RUSTFLUX_S3_BUCKET`、`RUSTFLUX_S3_ROOT` 和所用对象存储的 endpoint、region、凭证 |
| `rustflux-internal` | `RUSTFLUX_INTERNAL_TOKEN` |
| `rustflux-api` | `RUSTFLUX_TOKEN`、`RUSTFLUX_ADMIN_TOKEN` |
| `rustflux-postgres` | `url`，控制面使用的 PostgreSQL 连接配置 |
| `rustflux-metrics` | `token`，用于单独授权指标抓取 |

可用 [KEDA 示例](deploy/keda.yaml) 驱动两个 Worker Deployment 独立增减副本。Prometheus 逐个抓取控制节点上的 `/_metrics`，使用指标令牌和 `rustflux_cluster="rustflux"` 标签。各控制副本从 PG 主库读取业务指标，示例用 `max` 合并副本。本进程持有后台维护会话锁时，`rustflux_maintenance_leader` 为 1，其他副本为 0。队列有待处理数据或窗口到期时，`rustflux_worker_demand` 增加。没有可执行工作时，相应 Worker Pool 可缩为零。唤醒时间由抓取周期、KEDA 轮询和 Pod 启动时间共同决定。 [KEDA Prometheus scaler](https://keda.sh/docs/2.21/scalers/prometheus/)

窗口输入全部暂存后，处理时间窗口按截止时间登记定时器，事件时间窗口按结束时间等待 watermark。只有条件满足的窗口进入就绪队列。后台维护副本以 100 ms 周期检查到期定时器，提交唤醒后窗口进入可领取状态，计算槽位需求随之增加。同一次唤醒提交中，同一 Stream 的多个到期窗口合并计入 Warm Pool 需求。控制副本接管后从已提交的窗口数据重建定时索引。状态接口通过 `last_window_wake_ts` 返回最近一次窗口唤醒的 Unix 毫秒时间，窗口等待 Worker 时可显示 `waking`。

Pipeline 可用 `idle_suspend_ms` 启用作业级休眠，例如 `90000`。双路追平、租约结束且没有就绪窗口后，作业进入 `idle`，在空闲等待和 `draining` 期间，每个启用的通路保留至少一个目标槽位。最终清单持久化并由控制面确认后，作业进入 `suspended`，两路目标槽位归零。落盘的新写入、墙钟窗口到期和 watermark 使窗口就绪都能唤醒作业。唤醒记录在状态的 `job.last_wake` 中。若在最终清单发布过程中唤醒，旧清单可以继续发布，新作业状态保持有效。共享 Worker 池在所有作业均无槽位需求时可缩到零。

watermark 按 Stream 加锁。窗口输入已经全部暂存且只在等待 watermark 时，空闲计算 Worker 可直接返回。Worker 领取和确认使用流级锁，涉及 WAL 或 outbox 时追加对象锁。接入读取各分片的队首。多分片场景下，两条通路通常先根据队首选择分片，再展开该分片的租约。处理时间定时器到期可能改变调度顺序，此时计算通路会读取各候选分片的任务组。确认时读取该租约及下一批。检查点轮询先判断是否到期，到期时保留全部待计算输入。Worker 在等待控制面确认进度期间继续续租，续租只读流头部并更新租约期限。Stream 中继在推进源游标的同一个事务内，为目标流的对应回执开始计时。

休眠清单随双路游标保存 Pipeline 配置、计算版本、未过期回执、隔离引用、窗口状态和 watermark。配置、并行度或 watermark 变化、移除隔离记录、上游确认中继都可能使旧清单失效。导出前等作业重新进入 `suspended`，并核对休眠和已发布清单的 epoch。旧清单缺少独立计算版本时沿用当时的 Pipeline 版本。若窗口尚未关闭时只变更过原始通路等非计算配置，请先在升级后的源端重新生成休眠清单。

需要从 S3 恢复时，使用最终清单及其引用对象所在的专用前缀，启动使用新 PostgreSQL 数据库的控制面和接入端，并设置 `RUSTFLUX_RESTORE_MODE=1`。恢复模式暂停扫描孤儿对象。向恢复接口提交清单的 `epoch` 和 `sha256`（32 个字节组成的 JSON 数组）。可从 S3 文件名读取 epoch，并对清单原始字节计算 SHA-256。清单以每段最多 128 KiB 写入 PostgreSQL，完成校验后原子导入作业。中断后用原参数重试，可从已提交的位置继续。导入完成后重启至正常模式。若有 Stream 路由，先导入目标作业。恢复点以清单记录的游标为准。复用原前缀时，先停止原部署，并使用其最新休眠清单。若要长期保留恢复点或回到较早的恢复点，将清单及全部引用对象一并复制到独立前缀。

调整并行度时，控制面为对应 Stream 暂停发放新计算租约，等待在途计算报告完成或租约到期，再用一个数据库事务生效新并行度并记录 `rescale_epoch`。计算租约有效期为 6 秒，在途 Worker 每 2 秒续期。异常退出后，从最后一次成功续期起最多等待一个租约周期，之后其他 Worker 可以接管。接入和原始通路持续运行，原始通路直接采用目标并行度。通过 `PUT` 单独调整并行度也使用同一屏障，并保留窗口的配置版本。

启用 Pipeline 的 `autoscale: true` 后，控制面根据最近约 30 秒的接入量、每个槽位的实测消费速率及当前积压，计算 30 秒追平所需的槽位数。目标受 `parallelism` 和有积压的虚拟分片数限制，窗口到期可直接触发计算池。两个通路的目标可从状态接口的 `raw_target_slots`、`compute_target_slots` 查看。

可选的 [Warm Pool 清单](deploy/warm.yaml) 运行 `rustflux warm` 实例。控制面以最近 5 分钟的唤醒频率和启动时间估计量计算 1–16 个预热槽位的目标。预热实例已经初始化 DataFusion，会领取任意就绪计算任务。活跃的预热槽位从按需计算池目标中扣除。启用此清单时，按需池仍可归零，常驻预热容量由各作业共享。

在 EC2 Spot 上，可为数据面角色设置 `RUSTFLUX_AWS_SPOT_NOTICE=1`。进程通过 IMDSv2 检查中断通知，收到通知后停止领取新任务，完成在途任务后退出。分片后续从共享状态继续，异常退出则由租约到期接管。节点替换交由 EC2/EKS 调度。 [EC2 Spot 中断通知](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-instance-termination-notices.html)

SQL 阶段作为 DataFusion 视图执行，计算 Worker 通过租约领取工作。原方案中的固定连续分片区间、指定 Worker 预分配、分规格 Warm Pool 和按作业发放的 STS 凭证仍待实现。

## 刷新旧版休眠清单

从 v0.5.0 原地升级时，先备份元数据及对应的对象存储数据，记录高水位、两路游标和清单 epoch。暂停接入和配置变更，等待在途投递结束，先升级控制面，再升级 Worker 和接入端。检查 `/readyz`、各 API 副本 `GET /v1/overview` 返回的版本和流进度。原生集群还需确认多数派健康和各副本追赶情况。

如果原始通路变更时仍有未关闭的窗口，旧清单可能缺少继续计算该窗口所需的版本。升级已休眠的作业不会自动重发清单。若升级后已经完成新一轮休眠，核实新的 epoch 即可。否则，跨部署迁移前可在升级后的源端执行以下操作。

1. 暂停写入和其他配置变更，从 `GET /v1/streams/{id}/status` 记录 `checkpoint.epoch`，从 `GET /v1/pipelines/{id}` 保存完整的 `pipeline` 对象。
2. 仅将 `idle_suspend_ms` 临时改为另一个正数，用 `PUT /v1/pipelines/{id}` 提交完整配置。等到新的休眠清单发布后，用同一接口恢复原配置。重复提交相同配置不会触发重发。
3. 确认 `job.phase.state` 再次为 `suspended`，`job.phase.checkpoint_epoch` 等于 `checkpoint.epoch` 且大于临时配置对应的 epoch。核对原配置和两路游标后，再导出最终清单及其引用对象。

## 验证

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

S3 集成测试使用已创建、可写的测试 Bucket 和独立随机前缀。测试会启动并强杀本地子进程。请在专用测试 Bucket 上执行，测试输出会保留在该前缀下。

`killed_worker_replays_unconfirmed_prefix_and_only_advances_to_first_failure` 在第二个 HTTP 输出已到达时强杀 Worker。替代 Worker 使用相同键和字节重发，遇到 410 只确认第一个批次。接收端恢复后核对全部输出、双路游标和原接入回执。

`repairs_and_isolates_failed_compute_without_losing_accepted_input` 在 OrbStack + RustFS 上启动三个控制节点，验证修正 SQL 后使用原输入重试、隔离后同分片继续消费、双路游标独立推进，以及控制副本切换和重启后仍能读取隔离帧。

跨版本压测时，将两个 release 可执行文件保存到独立路径并核对 SHA-256。运行进程级集成测试时，可用 `RUSTFLUX_TEST_BINARY` 指定其中一个文件的绝对路径，默认使用 Cargo 为当前测试构建的可执行文件。

`serverless::` 用例使用生产槽位指标管理本地 Worker 子进程，验证真实进程归零、写入与窗口唤醒、新 PostgreSQL 数据库从 RustFS 清单恢复、跨分片事件时间 Join 和 HTTP inbox 重试去重。

`oversized_manifest_import_resumes_and_preserves_window_outputs` 验证 96 个窗口共享一个 v2 计划，再从 RustFS 恢复同一数据的超过 16 MiB 的 v1 最终清单，中途重启控制面后续传，核对窗口、回执与两路输出。`watermark_stall_enforces_stream_window_budgets_after_wal_drains` 分别验证窗口数和字节额度都能触发反压，推进 watermark 后恢复写入并回收额度。

`stalled_stream_commit_keeps_other_stream_writable` 在一个流的 WAL 已上传时阻塞其元数据事务，检查另一个流仍能通过独立控制副本完成写入。释放锁后重放原请求，校验序列和回执。

PG 集成测试使用 `psql` 和 `RUSTFLUX_TEST_PG_URL` 指定的专用测试实例。测试角色需要 CREATEDB 权限，每个用例创建并回收独立数据库。同步复制策略与实际服务一致。本地单库开发可显式设置 `RUSTFLUX_PG_ALLOW_STANDALONE=1`。

```sh
RUSTFLUX_TEST_PG_URL='postgresql://test@127.0.0.1/postgres?sslmode=disable' \
RUSTFLUX_TEST_S3_ENDPOINT=http://127.0.0.1:9000 \
RUSTFLUX_TEST_S3_BUCKET=rustflux-test \
RUSTFLUX_TEST_S3_ACCESS_KEY='<access-key>' \
RUSTFLUX_TEST_S3_SECRET_KEY='<secret-key>' \
cargo test --release --locked --test cluster -- --ignored --test-threads=1
```
