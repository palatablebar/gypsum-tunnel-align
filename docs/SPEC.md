# 领域规范与接口契约（SPEC）

## 1. 数据模型与校验规则

### 1.1 输入板材采样（`BoardMoistureSample`）

| 字段 | 类型 | 约束说明 |
| --- | --- | --- |
| `sample_id` | `str` | 非空唯一采样编号，批内规范排序后按此去重 |
| `zone_id` | `str` | 非空烘道温区标识（如 `ZONE-A` 至 `ZONE-D`） |
| `deck_level` | `int` | 烘道板层编号，默认范围 `[1, 12]` |
| `event_ts` | `int` | 非负事件时间戳（秒），用于因果水位截断 |
| `dry_basis_wetness` | `float \| None` | 干基湿份读数；`None`、非有限值或命中哨兵将被掩码隔离 |
| `exhaust_temp_c` | `float \| None` | 排湿风温读数（摄氏度）；无效值同上掩码隔离 |
| `steam_pressure_kpa` | `float` | 蒸汽压力（默认 `420.0`）；与湿份/排温同样以 `10**9` 微单位、`420.0 kPa` 锚点进入逐层定点归约与核账 |
| `slot_active` | `bool` | 槽位是否启用，`False` 时权重置 `0.0` |
| `board_broken` | `bool` | 是否断板，`True` 时权重置 `0.0` |
| `slot_mask` | `int` | `0` 表示空层填充占位，权重置 `0.0` |
| `shard_id` | `str` | 采集分片标识（默认 `shard-0`） |

### 1.2 工艺规则版本（`DryerRuleVersion`）

| 字段 | 说明 | 默认 v1 值 | 默认 v2 值 |
| --- | --- | --- | --- |
| `rule_version` | 唯一规则版本名 | `v1.0-std-gypsum` | `v2.0-high-density` |
| `target_wetness_pct` | 目标干基湿份锚点 | `12.5` | `10.8` |
| `max_exhaust_temp_c` | 排湿风温过烧上限 | `175.0` | `168.0` |
| `valve_step_lr` | 蒸汽调节阀基础步长 | `0.05` | `0.035` |
| `drift_temp_scale` | 过烧风险归一温度尺度 | `4.0` | `3.0` |
| `max_grad_norm` | 阀门梯度全局 L2 限幅阈值 | `2.5` | `1.8` |

## 2. 数值与一致性不变量

1. **五态批不变不变量**：对同一批含有效记录与掩码记录的输入样本，逐条流式、微批、整批、乱序、多分片合并五种路径生成的区段汇总均值、方差、阀门梯度和 SHA-256 摘要必须一致，数值最大绝对差 `<= 1e-12`。
2. **掩码零贡献不变量**：向任意批次追加任意数量的空层（`slot_mask=0`）、断板（`board_broken=True`）、停用槽或哨兵样本，有效区段均值、方差与摘要偏差严格为 `0.0`。
3. **高基线方差不变量**：对序列 `[B + d_i]`（`B = 10^7`）与 `[d_i]`，中心化方差绝对误差必须 `<= 1e-12`。
4. **因果水位不变量**：当 `watermark_ts` 设定时，`event_ts > watermark_ts` 的记录一律进入隔离名单，对当期统计量和检查点零影响。
5. **极端风险分归一不变量**：输入得分跨度达到 `[-1e5, +1e5]` 时，活跃温区归一权重全部有限且总和为 `1.0 ± 1e-12`，空温区权重恒为 `0.0`。
6. **幂等提交与精确撤回不变量**：重复提交相同 `(batch_key, rule_version)` 不改变检查点摘要；提交批次 B 后再撤回 B，检查点摘要必须恢复至提交 B 之前的原值。
7. **乐观锁与回滚隔离不变量**：使用过期 `expected_lock_epoch` 触发提交或版本切换必须返回 `OptimisticLockError`（HTTP `409`）；切换并回滚规则版本后，目标版本检查点与阀门累积器不受其他版本写入污染。
8. **逐层真实核账不变量**：`reconcile` 必须重放该版本下全部**未撤回**提交的 `TierDeltaPayload` 整数微单位（湿份一阶/二阶、排温一阶/二阶、阀门梯度、蒸汽压力一阶/二阶与计数、双锚点），逐 `(zone_id, deck_level)` 与 `tier_checkpoints` 全行字段比对；任何整数字段偏差（即使仅 1 个微单位）或物化均值最大绝对差 `> 1e-12` 都必须裁定 `FAIL` 并给出层级差异明细，禁止只核对记录条数。
9. **错版/非活跃/异常重传拒收不变量**：查询 `state`/`reconcile` 或回滚引用不存在的 `rule_version` 必须返回 `RuleVersionNotFoundError`（HTTP `404 rule_not_found`），不得回退返回现网活跃态；提交批次显式携带已注册但非活跃的 `rule_version` 必须返回 `RuleVersionInactiveError`（HTTP `409 code=rule_version_inactive`）；同一 `(batch_key, rule_version)` 以不同 `payload_digest` 或不同定点 deltas 重传必须返回 `AbnormalRetransmissionError`（HTTP `409 code=abnormal_retransmission`），相同负载重放保持幂等。
10. **自适应裁定与凭据不变量**：核账支持 `mode=adaptive|deep|shallow`；adaptive 下所有高风险批（湿份偏离锚点、排温超上限、压力偏离标称达阈值）强制深验，其余按指纹确定性排序后在 `deep_budget` 内抽样深验，`deep` 全量深验、`shallow` 仅做指纹与整数重放；各档深/浅批次数之和等于活跃批次数且同账本两次选择完全一致。每次裁定（含 `FAIL`）生成内容寻址凭据 `receipt_id=RCP-<sha256[:24]>` 与 `evidence_hash`，持久化于 `reconcile_evidence` 表，重启后可读取且 `verify_evidence_receipt` 重算哈希一致。
11. **并发撤回与重启一致不变量**：同一编排器上的提交/撤回/核账经操作锁串行化，存储事务以 `BEGIN IMMEDIATE` 与 `RLock` 保护；同一批次并发或重复撤回第二次起返回 `already_retracted`；文件库关闭重开后核账的 `verdict`、`checkpoint_digest`、`snapshot_digest` 与凭据 `receipt_id` 必须与重启前一致。长班次（数百批）核账复杂度保持线性、固定 `(zone, deck)` 整数桶工作集，耗时与内存不得随批次数超线性增长。

## 3. CLI 命令规范

- `python3 -m gypsum_tunnel_align.cli demo [--seed 9909] [--db :memory:]`
- `python3 -m gypsum_tunnel_align.cli bench [--items 800] [--batches 8] [--seed 9909]`
- `python3 -m gypsum_tunnel_align.cli fault-replay [--seed 9909]`（别名：`fuzz`）
- `python3 -m gypsum_tunnel_align.cli reconcile [--rule-version ...] [--mode adaptive|deep|shallow] [--deep-budget N] [--db :memory:]`（别名：`audit`；裁定 `PASS` 退出码 0，`FAIL` 退出码 2）
- `python3 -m gypsum_tunnel_align.cli serve [--host 0.0.0.0] [--port 8000] [--db :memory:]`

## 4. HTTP 接口契约

- `GET /healthz` -> `200 OK`
- `GET /routes` -> `200 OK`
- `POST /api/v1/dryer/decks` -> `200 OK` / `400 Bad Request` / `404 Not Found` / `409 Conflict`
  - 提交体可选 `rule_version`：缺省或等于当前活跃版本时写入活跃分区；指向已注册非活跃版本 -> `409 {"error":"optimistic_lock_conflict","code":"rule_version_inactive"}`；未知版本 -> `404 rule_not_found`。
  - 同一 `(batch_key, rule_version)` 相同负载重放 -> `200` 且 `commit.idempotent_replay=true`、摘要不变；不同负载/定点 deltas 的异常重传 -> `409 {"code":"abnormal_retransmission"}` 且原账本不被改写。
  - `action="retract"` 撤回已提交批次；重复撤回幂等返回 `already_retracted=true`。
- `GET /api/v1/dryer/state[?rule_version=...]` -> `200 OK`；未知 `rule_version` -> `404 rule_not_found`（已注册的非活跃版本仍可查询其隔离分区）。
- `GET /api/v1/dryer/reconcile[?rule_version=...][&mode=adaptive|deep|shallow][&deep_budget=N]` -> `200 OK`（核账裁定在响应体 `verdict`/`audit`/`evidence` 中给出，`FAIL` 仍为 `200` 并留下凭据）；未知版本 -> `404`；非法 `mode` -> `400`。
- `GET /api/v1/dryer/evidence[?receipt_id=...][&rule_version=...][&limit=N]` -> `200 OK`；按 `receipt_id` 查无 -> `404 evidence_not_found`。
- `POST /api/v1/dryer/rollback` -> `200 OK` / `400 Bad Request` / `404 Not Found` / `409 Conflict`
- 未知路径 -> `404 Not Found`

## 5. 二期扩展契约预留

1. **混排微批打包契约**：后续版本可在 `POST /api/v1/dryer/decks` 请求体增加可选字段 `packing_window_sec` 与 `allow_mixed_zones`，保持向后兼容。
2. **影子版本对账契约**：后续版本可在 `GET /api/v1/dryer/reconcile` 返回体中增加 `shadow_rule_diff` 块用于灰度版本双轨对比。
3. **分片降权与增量快照契约**：后续版本可在 `tier_checkpoints` 旁增加 `shard_reliability_weights` 表与增量对账游标，不破坏既有三表结构。
