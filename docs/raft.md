# OpenRaft 对照构建

在本分支使用 `cargo build --release --locked --features raft` 编译对照版本。控制与数据面使用同一构建产物。部署时同时应用 `deploy/raft-control.yaml` 和 `deploy/core.yaml`，镜像须使用该对照构建。

Raft 快照将重复的计算配置编码成引用，将快照数据写入 Raft 数据目录中的独立文件。快照文件与目录项同步成功后，redb 事务才发布文件名和元数据。读取方取得文件句柄后可继续读取上一代，备份和迁移应包含整个数据目录。本地存储故障导致 Raft 停止时，控制进程以非零状态退出。Kubernetes 会重启容器；磁盘写满时需要先释放空间，重启后沿用原 PVC 恢复。控制节点重启时逐块解码，Raft 节点间传输用数据目录下的临时文件接收。每个 256 KiB 快照分块的 RPC 时限为 10 秒，最后一块的确认包含快照解码与持久化。旧 JSON 快照可直接读取，后续生成的快照采用新格式。旧二进制无法读取新格式，升级或回退需要按同一 Raft 组规划版本切换并保留原始备份。

`rustflux all` 启动单节点开发模式。生产拓扑分别运行 `control`、`ingest`、`raw` 和 `compute`。用 `RUSTFLUX_RAFT_MEMBERS=1=http://a:8080,2=http://b:8080,3=http://c:8080` 声明固定成员，控制节点分别设置 `RUSTFLUX_RAFT_ID` 和独立的 `RUSTFLUX_RAFT_DB`，仅指定节点设置 `RUSTFLUX_RAFT_BOOTSTRAP=1`。部署示例在 0 号 Pod 重启时也保留这个设置，由 OpenRaft 检查持久化的初始化状态；首次启动配置出错后可修正配置并重启，已有成员关系继续生效。数据面可以只设置 `RUSTFLUX_CONTROL_URLS`。内网应限制控制端口访问，并根据部署网络配置传输加密和 Sink 出站访问。

当前 Raft 成员固定，运维时应保留控制面多数节点及其持久卷。SQL 阶段作为 DataFusion 视图执行，计算 Worker 通过租约领取工作。原方案中的固定连续分片区间、指定 Worker 预分配、分规格 Warm Pool 和按作业发放的 STS 凭证仍待实现。

`restores_snapshot_with_a_full_dual_lane_backlog` 可在 OrbStack 中连接 RustFS，生成 4,096 个双路待处理批次并确认触发了 Raft 快照。用例在 Worker 启动前记录恢复耗时和控制进程峰值 RSS，随后核对两路输出、游标、积压字节、窗口检查点和幂等回执。

`catches_up_after_interrupting_a_large_raft_snapshot` 在同一 OrbStack Linux 环境启动三个控制节点，用 RustFS 存放 WAL 和计算结果。准备积压时遇到控制请求暂时失败，用同一 WAL 对象键和原批次重试。落后节点收到至少 2 MiB 快照数据后，测试关闭其入站 Raft TCP 连接并阻断出站 Raft 请求 2 秒。重新连通后，在 3 MiB 偏移处对每次请求额外延迟 350 毫秒，验证该块得到确认。用例记录重新连通后首个成功块的偏移、快照安装和日志尾部追平耗时，以及接收进程的峰值 RSS（`/proc` 的 `VmHWM`）。随后让恢复节点当选 leader，核对积压字节及独立推进的双路游标，重试快照及日志尾部记录的幂等令牌，并逐条验证两路各 12,292 条输出。可按用例名过滤，并加 `--nocapture` 查看测量结果。

运行快照及传输用例时使用 `cargo test --locked --features raft --test cluster -- --ignored`，并配置 README 中的测试 Bucket。
