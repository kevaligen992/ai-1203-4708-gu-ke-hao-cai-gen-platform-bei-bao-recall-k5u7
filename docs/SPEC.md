# 骨科耗材跟台备包召回技术规格（SPEC）

## 1. 业务背景与目标

骨科手术跟台备包需在术前根据手术部位、入路方式、主植入物目标尺寸与临床备注，快速拼装主钉板、锁定螺钉与配套导向套筒，并在出库前确保任何被药监召回、注册证过期、灭菌批次留置或临近无菌效期下限的耗材绝对不被放行。同时，配包结果需留存与当时停售快照强绑定的可验证电子凭证，便于术后追溯。

## 2. 模块拓扑与依赖边界

系统按 8 个独立领域子包组织，严格遵循有向无环依赖（DAG），跨子包调用仅通过各子包 `__init__.py` 公开门面进行：

```text
M1 surgery_order_intake ──┬──▶ M2 implant_spec_recall ──┐
                          ├──▶ M3 tray_compat_graph  ───┼──▶ M6 kit_rank_fuser ──▶ M7 sterile_dispatch_log
                          ├──▶ M4 case_history_recall ──┘           ▲                    ▲
                          │                                         │                    │
                  M5 license_ban_enforcer ──────────────────────────┘                    │
                                                                                         │
                  M8 tray_pool_scheduler ────────────────────────────────────────────────┘
                  (复用 M7 台账查询；托盘锁、撤单与急诊裁定共用 SQLite WAL 事务)
```

编排层 `dispatch_workflow.py` 串联 M1–M8，`vault_storage.py` 封装 SQLite WAL 存储表，`kit_cli.py` 与 `kit_http_api.py` 提供薄入口。

## 3. 核心数据契约

### 3.1 手术申请单（M1 `SurgicalOrder`）
- 字符串保形编码：`order_id`、`hospital_code`、`requested_sku`、`requested_license` 仅接受字符串，严禁经数值类型转型导致前导零丢失。
- 校验规则：`surgery_date` 须满足合法 `YYYY-MM-DD`；`anatomy` 必填；`target_diameter_mm` ∈ `(0.5, 40.0]`、`target_length_mm` ∈ `(5.0, 500.0]`、`quantity` ∈ `[1, 64]`。
- 脏单策略：单条字段异常不会中断整批，记录原因并写入 `OrderIntakeBatch.rejected`。

### 3.2 注册证停售规则与快照（M5 `LicenseBanSnapshot`）
- 规则动作：`BLOCK`（硬拦截）与 `ALLOW_WITH_WARN`（附提示放行）。
- 优先级档位：见 `configs/ban_policy.json`（`NMPA_RECALL_BAN=100` > `LICENSE_EXPIRED_BAN=90` > `STERILITY_LOT_HOLD=75` > `HOSPITAL_TEMP_LIMIT=50` > `EMERGENCY_WAIVER=30`）。
- 生效时间窗：统一采用左闭右开 `[effective_from, effective_to)`，相邻窗口（前窗终点等于后窗起点）视为零重叠，交集非空时生成 `VersionOverlapConflict`，并在 `strict_overlap_reject=true` 时拒绝发布。
- 快照指纹：对规范化排序后的规则与策略版本计算 SHA-256 `snapshot_hash`，持久化至 SQLite `ban_snapshots` 表。

### 3.3 三路召回与融合校准（M2 / M3 / M4 / M6）
- **M2 规格召回**：综合解剖部位匹配、入路匹配、词袋余弦相似度与直径/长度高斯核；空目录或空正样本评估批次返回显式状态与有限指标，不产生除零或伪高分。
- **M3 托盘兼容图谱**：建图前使用 Kahn 拓扑排序检测阶段环依赖；缓存键由 `ban_snapshot_hash` 与图超参（`max_hops`、`hop_decay`、`catalog_digest`）联合哈希构成，任意变更自动失效重建。
- **M4 历史跟台召回**：根据历史展示位次计算位置倾向分 `p(r) = 1 / (1 + ln(1 + r))^gamma` 并采用截断 IPS 权重纠偏；批推理采用动态填充 + 精确长度掩码，单条与混长批量推理误差控制在 `1e-9` 内。
- **M6 融合与 OOD 拒识**：各路先转 RRF + 百分位秩分数再按 `configs/fusion_calibration.json` 权重融合，单路线性放大 1000 倍不改变排序；停售命中直接移出 `approved_items` 并写入 `blocked_items`；未知解剖部位或低支持度高能量样本触发 `OOD_REJECTED`；全候选取空或全被拦截返回 `ALL_BLOCKED` / `NO_CANDIDATE` 安全态。

### 3.4 持久化与原子凭证（M7 `SterileDispatchLogService`）
- SQLite 开启 `PRAGMA journal_mode=WAL` 与 `synchronous=NORMAL`，表 `sterile_dispatches` 通过 `ban_snapshot_hash` 关联当时停售规则快照。
- 凭证文件通过临时文件写入、`fsync` 后 `os.replace` 原子落盘至 `export_dir`，并记录 canonical JSON 的 SHA-256；`verify_receipt` 可检出文件缺失或任何字节篡改。
- **派单幂等**：`dispatch_idempotency` 表以 `(idempotency_key, request_fingerprint)` 为主键，幂等键默认取 `order_id`，指纹取融合计划 canonical SHA-256。同单超时重发或批表重复导入命中既有映射时直接重放首笔台账与凭证路径，不重复落账、不改写原凭证文件；并发下同键同指纹在事务内二次校验，败者清理孤儿凭证文件。计划内容变化（如停售快照更新）产生新指纹，属正当新派单。

### 3.5 复用托盘档期与急诊裁定（M8 `TrayPoolScheduler`）
- **灭菌周转窗档期**：窗键 `window_key` 取手术日期（同日灭菌周转窗），每窗 × 托盘组的可周转套数由 `configs/tray_pool.json` 配置（`default_turnover_sets` 兜底）。`tray_locks` 表记录每次锁台，`UNIQUE(dispatch_id, tray_group)` 防二次锁盘。
- **容量约束**：编排层将台账写入、幂等映射与锁台插入置于同一事务临界区（`SterileVault` 互斥锁 + SQLite WAL 串行写），占用清点与插入原子完成；达到可周转套数即抛 `TrayPoolExhausted` 并整体回滚，发包占用绝不超发，未锁到托盘的排台不落账。
- **术前撤单释盘**：`cancel_dispatch` 生成撤单凭证（原子 JSON + SHA-256，入 `dispatch_cancellations`），托盘锁置 `RELEASED` 并回写凭证摘要；原配包凭证文件原样留存（`verify_receipt` 仍通过），名额即时回归排台。撤单按 `dispatch_id` 唯一约束幂等，重复撤单重放首份凭证。
- **急诊开台前裁定**：`adjudicate_emergency` 在窗内名额耗尽且仅剩已锁给择期、尚未出库（`handover_started=0`）的托盘时，依据两项事实裁定：① 撤单凭证是否完整（已登记撤单经 `verify_cancellation` 核验，或随请求出示的凭证字段完整、归属一致、时间戳合法）；② 实物交接是否已开始。凭证完整且交接未开始 → `RECLAIM_ELECTIVE`：择期锁置 `RECLAIMED`，同事务插入 `EMGRES-` 前缀急诊预留锁，占用总额不变；急诊正式发包时按单号收养预留锁，不重复占额。凭证缺失/不完整或交接已开始 → `EMERGENCY_REPLAN`（急诊改配，择期占用不动）。窗内尚有空闲名额 → `DIRECT_ASSIGN`。裁定结论与证据链原子落盘为裁定凭证（`emergency_rulings` + JSON），`verify_ruling` 可独立核验篡改。

## 4. 配置文件说明

- `configs/ban_policy.json`：定义 `policy_version`、`default_shelf_buffer_days`、`priority_tiers` 与 `strict_overlap_reject`。
- `configs/fusion_calibration.json`：定义 `fusion_version`、`rrf_k`、`channel_weights`、`compat_max_hops`、`compat_hop_decay`、`history_ips_gamma`、`calibration_temperature`、`ood_energy_threshold`、`ood_min_channel_support`、`top_k`。
- `configs/tray_pool.json`：定义 `pool_version`、`default_turnover_sets` 与各托盘组 `turnover_sets`（单个灭菌周转窗内可周转套数上限）。

## 5. 样例数据与预期行为

- `sample_data/implant_catalog.json`：包含股骨远端、胫骨平台与腰椎耗材，覆盖前导零编码（如 `008412`、`008490`、`000931`、`000990`）。
- `sample_data/license_bans_2026.json`：对 `008490` 同时存在高/低优先级停售规则与时间窗重叠案例。
- `sample_data/surgical_cases_history.jsonl`：历史跟台记录与展示位次 `display_ranks`。
- `sample_data/orthopedic_orders_mixed.csv`：混合 6 条申请单——`004201`~`004203` 为正常单（`004201` 触发停售拦截 `008490`），`004204` 为颅底 OOD 单触发拒识，`004205`（非法日期）与 `004206`（缺部位与非法维度）进入脏单隔离。
