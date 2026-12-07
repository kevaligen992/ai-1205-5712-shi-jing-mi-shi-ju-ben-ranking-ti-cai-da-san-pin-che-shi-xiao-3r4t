# 系统设计文档 · 实景密室剧本精排与题材打散拼车时效重排（`escape_room_rank`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 视觉形态：CLI/API（纯后端）
- 核心机制：结合玩家恐怖承受度与人数匹配的温度校准打分、半开预约窗与拼车缺一提权、五题材滑动窗口 MMR 多样性重排、Hamilton 最大余额法门店/GM 席位守恒分配、IPS 逆倾向去偏与策略版本哈希缓存失效。
- 使用者与场景：周末实景密室门店排期与推荐引擎工程师在离线基准、退化数据与热更新策略下验证终排单质量、席位守恒与版本传播一致性。
- **业务对象与输出**：对象：玩家周末密室场次候选与恐怖/推理题材间隔及拼车成团倒计时；结果：满足题材打散、临开场缺一提权与去曝光疲劳的场次终排单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 恐怖匹配与校准评分 | 计算玩家恐怖承受度、人数契合与温度校准概率，并拒识 OOD 异常剧本 | `POST /api/v1/escape/thrill-score` | `src/escape_room_rank/room_thrill_scorer/contracts.py` `src/escape_room_rank/room_thrill_scorer/thrill_model.py` `src/escape_room_rank/room_thrill_scorer/service.py` | `tests/test_room_thrill_scorer.py` |
| 拼车缺一时效与仲裁 | 校验半开锁场区间、裁决多规则优先级并计算临开场缺一提权 | `POST /api/v1/escape/carpool-urgency` | `src/escape_room_rank/carpool_gap_urgency/contracts.py` `src/escape_room_rank/carpool_gap_urgency/gap_urgency.py` `src/escape_room_rank/carpool_gap_urgency/service.py` | `tests/test_carpool_gap_urgency.py` |
| 题材滑动窗口打散 | 对 Horror/Mystery/Mechanism/Emotional/SciFi 执行滑动窗口 MMR 重排并算安全指标 | `POST /api/v1/escape/theme-spread` | `src/escape_room_rank/theme_sliding_spread/contracts.py` `src/escape_room_rank/theme_sliding_spread/theme_diversifier.py` `src/escape_room_rank/theme_sliding_spread/service.py` | `tests/test_theme_sliding_spread.py` |
| 门店与主持人配额守恒 | 按 Hamilton 最大余额法分配门店名额并校验同 GM 档期不冲突 | `POST /api/v1/escape/gm-quota` | `src/escape_room_rank/gm_slot_quota/contracts.py` `src/escape_room_rank/gm_slot_quota/gm_allocator.py` `src/escape_room_rank/gm_slot_quota/service.py` | `tests/test_gm_slot_quota.py` |
| 曝光疲劳与 IPS 去偏 | 对异构召回分执行 Z-Score 归一化、位置逆倾向纠偏与重玩衰减 | `POST /api/v1/escape/fatigue-debias` | `src/escape_room_rank/repeat_play_penalizer/contracts.py` `src/escape_room_rank/repeat_play_penalizer/fatigue_debiase.py` `src/escape_room_rank/repeat_play_penalizer/service.py` | `tests/test_repeat_play_penalizer.py` |
| 策略版本与失效传播 | 在 SQLite WAL 维护版本与哈希，乐观锁发布或回滚并触发下游缓存失效 | `POST /api/v1/escape/policy/publish` | `src/escape_room_rank/escape_rank_registry/contracts.py` `src/escape_room_rank/escape_rank_registry/rank_wal.py` `src/escape_room_rank/escape_rank_registry/service.py` | `tests/test_escape_rank_registry.py` |
| 重排轨迹与消融审计 | 持久化每次终排单轨迹、理由码分布与原序对比消融增量 | `GET /api/v1/escape/traces` | `src/escape_room_rank/escape_rerank_trace/contracts.py` `src/escape_room_rank/escape_rerank_trace/rerank_vault.py` `src/escape_room_rank/escape_rerank_trace/service.py` | `tests/test_escape_rerank_trace.py` |
| 急拼锁座与退票对账 | 急拼入口事务化锁座、幂等超时重试、门店部分回传对账、并发容量守恒与退票后人数冻结 | `POST /api/v1/escape/seat-locks` `POST /api/v1/escape/seat-availability` | `src/escape_room_rank/urgent_seat_lock/contracts.py` `src/escape_room_rank/urgent_seat_lock/seat_guard.py` `src/escape_room_rank/urgent_seat_lock/seat_ledger.py` `src/escape_room_rank/urgent_seat_lock/service.py` | `tests/test_urgent_seat_lock.py` `tests/test_urgent_seat_lock_http.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 极端得分数值溢出稳定性 | 极端评分 Logits 达到 ±500；直觉处理易导致：直接 `exp(x)` 溢出报错或产生 `NaN/Inf` | 减去最大值 `max(x)` 计算稳定 Softmax 与 LogSumExp | `src/escape_room_rank/room_thrill_scorer/thrill_model.py:34` | `tests/test_room_thrill_scorer.py::TestRoomThrillScorer::test_extreme_logits_softmax_stability` |
| 置信度校准与分布外拒识 | 异常越界剧本特征获高概率放行；直觉处理易导致：未校准 Logits 直接当概率且对 OOD 样本输出高置信 | 温度缩放降低 ECE 并结合特征距离与自由能阈值拒识 | `src/escape_room_rank/room_thrill_scorer/thrill_model.py:167` | `tests/test_room_thrill_scorer.py::TestRoomThrillScorer::test_temperature_calibration_and_ood_rejection` |
| 半开时间与数值区间边界 | 整点锁场时刻边界归属重叠；直觉处理易导致：双闭区间 `[open, kickoff]` 导致整点开场仍可拼车 | 采用半开区间 `[open_ts, kickoff_ts)` 判定边界 | `src/escape_room_rank/carpool_gap_urgency/gap_urgency.py:23` | `tests/test_carpool_gap_urgency.py::TestCarpoolGapUrgency::test_half_open_kickoff_window_boundaries` |
| 规则优先级冲突仲裁 | 停服维护与早鸟提权规则同命中；直觉处理易导致：按输入数组顺序覆盖导致结果随排列波动 | 基于显式优先级表排序裁决并输出被覆盖规则清单 | `src/escape_room_rank/carpool_gap_urgency/gap_urgency.py:32` | `tests/test_carpool_gap_urgency.py::TestCarpoolGapUrgency::test_rule_priority_order_invariance` |
| 空集与零正样本安全评测 | 空候选集或全零相关度场次；直觉处理易导致：计算 NDCG 或 ILD 时 `0/0` 除零崩溃 | 返回 `EMPTY_CANDIDATES` / `ZERO_RELEVANCE_SET` 状态码与 `0.0` | `src/escape_room_rank/theme_sliding_spread/theme_diversifier.py:35` | `tests/test_theme_sliding_spread.py::TestThemeSlidingSpread::test_empty_and_zero_relevance_metrics_safe` |
| 离散配额舍入守恒分配 | 多门店周末场次配额舍入漂移；直觉处理易导致：各店分别 `round()` 后总和偏离可用主持人总槽位 | 使用 `Decimal` 精度 Hamilton 最大余额法守恒分配 | `src/escape_room_rank/gm_slot_quota/gm_allocator.py:13` | `tests/test_gm_slot_quota.py::TestGmSlotQuota::test_hamilton_largest_remainder_conservation` |
| 多路异构分数融合与位置纠偏 | 异构召回分直接相加与首屏位置偏置；直觉处理易导致：放大某路原始分倍数即垄断排序，深位高质场次被埋没 | 各路独立 Z-Score 归一化并结合 IPS 逆倾向加权纠偏 | `src/escape_room_rank/repeat_play_penalizer/fatigue_debiase.py:61` | `tests/test_repeat_play_penalizer.py::TestRepeatPlayPenalizer::test_ips_debiasing_and_scale_invariant_fusion` |
| 版本与参数变更缓存自动失效 | 更新题材窗口或提权参数后复用旧缓存；直觉处理易导致：下游缓存仅按场次 ID 索引，配置变更后仍读陈旧结果 | 发布版号生成 `(edition_id, config_hash)` 并同步清空下游缓存 | `src/escape_room_rank/escape_rank_registry/rank_wal.py:182` | `tests/test_escape_rank_registry.py::TestEscapeRankRegistry::test_policy_edition_hash_invalidates_caches` |
| 两队并发争最后席位超售 | 两个线程同时读到相同余座并各自占座；直觉处理易导致：应用层先查后插无串行化，锁座总数突破 `max_party` | 单条 `BEGIN IMMEDIATE` 事务内重读台账余座，SQLite 写锁串行化提交，败者返回 `SESSION_FULL` | `src/escape_room_rank/urgent_seat_lock/seat_ledger.py` | `tests/test_urgent_seat_lock.py::TestUrgentSeatLock::test_two_teams_racing_last_seats_never_exceed_capacity` |
| 锁座超时重试重复占座 | 调用方超时后重发同一笔锁座；直觉处理易导致：每次请求新插订单，同一队伍占两份席位且查不到原结果 | 以客户端 `request_id` 为主键的幂等台账，重试返回原结果（`duplicate=true`）并支持按键回查 | `src/escape_room_rank/urgent_seat_lock/seat_ledger.py` | `tests/test_urgent_seat_lock.py::TestUrgentSeatLock::test_timeout_retry_returns_original_result_without_double_occupy` |
| 门店部分回传与人数未同步 | 门店只回传部分锁座/退票结果或人数快照滞后；直觉处理易导致：把未确认场次当有余座推荐，放出兑不了的座位 | 未回传订单保持 `PENDING` 继续占座、`headcount_synced=false` 场次拒推（`STORE_SYNC_UNKNOWN`），可约性由系统对账裁决 | `src/escape_room_rank/urgent_seat_lock/seat_guard.py` | `tests/test_urgent_seat_lock.py::TestUrgentSeatLock::test_partial_store_callback_leaves_missing_orders_pending` |
| 退票后晚到人数回写判定 | 退票确认后迟到的人数快照把余座和缺一成团判定改回旧值；直觉处理易导致：已释放席位被重新计满、推荐结论抖动 | 退票即冻结场次并钉住 `confirmed_players`，迟到人数写入被拒绝并落 `STALE_HEADCOUNT_IGNORED` 审计事件 | `src/escape_room_rank/urgent_seat_lock/seat_ledger.py` | `tests/test_urgent_seat_lock.py::TestUrgentSeatLock::test_confirmed_refund_releases_seats_then_freezes_late_headcount` |

## 4. 核心不变式与一致性约束

- 精度不变量：稳定化 Softmax 在 ±500 极端输入下相对 `Decimal` 参考基线最大绝对误差 `< 1e-6`；温度校准后 ECE 严格低于未校准值。
- 守恒与顺序不变量：Hamilton 分配后各门店分配之和严格等于 `min(total_slots, sum(branch_caps))`；拼车规则打乱输入顺序后仲裁结论完全一致；任一通道分数放大 100 倍后 Z-Score 融合排序保持不变。
- 版本传播不变量：`escape_rank_registry` 发布或回滚策略后，下游 `carpool_gap_urgency`、`theme_sliding_spread`、`gm_slot_quota` 缓存全部清空并记录到 `escape_rerank_trace`。
- 锁座容量不变量：任意场次 `HELD + PENDING` 锁座之和不超过 `max_party - confirmed_players`；`request_id` 任意重试次数后全库只存在一条订单，占用席位不随重试增长。
- 退票冻结不变量：退票确认后场次的 `remaining_seats` 与 `seats_needed_to_form` 在后续任意人数快照下保持退票时刻取值，且冻结场次不会因同步标记抖动而重新放出席位。

## 5. 运行边界与非目标范围

- 当前版本聚焦纯标准库 CPU 在线重排与规则核验，不包含门店实时门禁硬件物联网状态同步或在线支付扣款事务；`urgent_seat_lock` 覆盖锁座/退票的本地事务台账与门店回传对账，支付渠道侧的资金清算不在范围内。
