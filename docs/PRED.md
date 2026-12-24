# 回放监测与阈值告警

## 新版回放

先加载 `source scripts/env.sh`，使用项目 .venv。启动方式见 [README](../README.md)。`scripts/start-streaming.sh` 在既有 MySQL 库检查并初始化 [回放表和视图](../sql/replay.sql)，不改旧表。以下命令每次先发 100 条，再从下一条续播。

```bash
.venv/bin/python -I collector/flight_replay.py --reset --limit 100 --speedup 1440
.venv/bin/python -I collector/flight_replay.py --speedup 1440
```

- Ctrl+C 或 --limit 暂停。续播可变更速度，输入范围、记录内容与输出文件需保持一致。--reset 开新批次，--loop 逐轮生成独立 ID。不要截断 Flume 日志。默认进度文件为 data/logs/flight_events.offset，API 可用 REPLAY_OFFSET 指向自定义文件。
- source_time 是始发地计划时间，跨机场汇总比较各地相同钟点，不能解释为同一 UTC 时刻。event_time 为发送 UTC 时间，processed_at 为处理记录时间。倍速只调整发送间隔。历史天气取本地 data/weather/parts 的机场、日期和小时，数据来自 collector/weather_history.py。匹配数表示找到小时记录，个别观测值仍可缺失。缺站缺时留空。
- Spark 对带 run_id 的消息使用独立检查点，按 source_time 截取分钟。首次从 Kafka 最早可用位置读取，以后恢复位点。replay_event 按 run_id、seq 去重，replay_kpi 视图提供分钟统计。回放不受旧流的墙钟水印约束。HBase airport_realtime 键为 run_id|airport|YYYY-MM-DD HH:MM，flight_detail 仍沿用原航班键。Parquet 在 /flight/dws/replay_kpi/run_id=…/batch_id=… 下，按机场分钟取最大 batch_id 的快照。
- /api/realtime/snapshot 返回当前批次发送数、入库数、待同步数、天气匹配数、最后业务时间、最近入库间隔和图表。大屏汇总 (最新业务分钟 − 60 分钟, 最新业务分钟]，趋势按有记录的分钟展示。发送心跳中断超过 30 秒标记中断，积压且恢复运行、上次入库均已超过 60 秒标记过期。完成发送时仍有积压会显示等待入库。无新版进度文件时走原实时统计，超过 60 秒无更新标记过期。原 /api/realtime/kpi、/api/realtime/trend 和 /api/alerts 保留无批次口径。
- 每个机场在滑动 60 分钟内至少有 5 个有效起飞样本才告警。5 是演示默认值。沿用下文 WARN、CRITICAL 阈值，持续越界合并，记录首次触发、最近更新、最高等级、触发次数。恢复正常或样本过期后记录恢复时间，指标保留最后触发值。每个微批按当前批次完整历史重算，支持乱序修正。此方式面向单机短期演示，超长回放的重算成本会增长。旧批次数据不会自动清理。
- 等待发送数与入库数相等后运行 `.venv/bin/python scripts/verify_replay.py`，检查序号连续性、天气数量、窗口行数、告警状态和 HBase 对账。可加 --offset-file 指定状态文件，加 --parquet 指向本地复制的 replay_kpi 根目录复核 Parquet。各存储间没有分布式事务，失败时保留检查点重试，写入过程中可能短暂不一致。

## 无批次实时事件与历史演示记录

## 一、近 60 分钟趋势的数据来源

链路如下：

```text
flight_replay.py
  → data/logs/flight_events.log
  → Flume taildir (flightAgent)
  → Kafka flight-events
  → Spark Structured Streaming: spark/streaming/realtime_kpi.py
  → MySQL ads_realtime_kpi
  → Spring Boot /api/realtime/trend?minutes=60
  → Vue Dashboard 趋势图
```

关键处理在 [spark/streaming/realtime_kpi.py](../spark/streaming/realtime_kpi.py)：

- Kafka 读取 `flight-events`，解析 JSON；
- `withWatermark("event_time", "5 minutes")`；
- **1 分钟滚动窗口**，按 `origin` 聚合：
  - 有效起飞样本为未取消且 dep_delay 有值的航班。delayed_flights 仅统计有效样本中延误至少 15 分钟的航班。
  - departures 包含有效样本和取消航班，eligible = departures − cancelled。准点率为 1 − delayed_flights / eligible。平均延误按有效数加权。无样本时 MySQL 非空数值列用 0 占位，API 返回 null。
- Spark 将同一完整窗口更新到 MySQL 和 HBase airport_realtime，迟到事件可修正结果。HDFS 追加每次更新的快照，不能将所有快照直接求和。旧数据未回填，历史缺失值无法仅靠汇总表还原。

趋势接口在 [api/src/main/java/com/flight/api/service/QueryService.java](../api/src/main/java/com/flight/api/service/QueryService.java)：

```sql
SELECT stat_time, SUM(departures), SUM(delayed_flights), ...
FROM ads_realtime_kpi
WHERE stat_time >= DATE_SUB(
  (SELECT MAX(stat_time) FROM ads_realtime_kpi),
  INTERVAL ? MINUTE
)
GROUP BY stat_time
ORDER BY stat_time
```

所以它不是“当前墙钟前 60 分钟”，而是**最新一批回放 KPI 之前 60 分钟**。当前 KPI 数据：

- 2,212 行，时间范围 **2026-11-23 14:21 ~ 16:24**
- 因此趋势图显示 **16:14–16:24 的 11 个点**
- 这不是空数据，而是上一轮完整回放留下的数据

## 二、实时告警的数据来源

告警和 KPI 在**同一个流式批处理**里产生，规则在 [realtime_kpi.py](../spark/streaming/realtime_kpi.py)：

```text
avg_dep_delay > 30 分钟  或  delayed_ratio > 0.30
```

- `delayed_ratio = delayed_flights / eligible`
- 级别：
  - `CRITICAL`：`avg_dep_delay > 60` 或 `delayed_ratio > 0.5`
  - 其他满足条件的为 `WARN`
- 先写 KPI 获取机场分钟行锁，同事务更新对应告警。首次越界插入，持续越界更新，恢复写 RECOVERED。相同窗口再次越界复用原记录。查询条数限制只作用于展示。
- /api/alerts 按最新 KPI 分钟取仍满足规则的机场，结合 KPI 重新计算级别和原因，按机场合并历史重复记录。跨分钟各自保留历史，旧告警不删除。

## 三、是否做到了“实时预警”？

要分两层看：

### 1. 实时监控 + 阈值告警：做到了

- 链路是真正的流式链路：Kafka → Spark Structured Streaming → MySQL；
- 微批触发间隔 **10 秒**，窗口 **1 分钟**；
- 窗口数据正常会在下一个微批写入 MySQL，端到端大约 **10–20 秒**；
- 5 分钟 watermark 允许迟到事件继续修正窗口结果；
- HBase sink 也是独立消费 Kafka，只写 `flight_detail`，成功后手动提交各分区位点。三次写入失败即退出，保留未提交批次供重启重试。

在回放运行时，大屏数字和告警确实会随事件增长。

### 2. 预测式“提前预警”：没有做到

当前告警是**基于已经发生的起飞延误**：

- 事件里的 `dep_delay` 是起飞后的实际值；
- 告警含义是“某机场最近一分钟已经出现较多延误”，属于**事后/准实时告警**；
- 不是“某航班将在 2 小时后延误”的提前预警。

当前 ML 模型是**批处理离线打分**：

- `train_model.py` 对 2023 测试集生成 `ads_predictions`；
- 没有把模型加载进 Streaming 或在线服务；
- 因此预测页是历史评分结果，不会随实时事件变化。

另外，当前 KPI 会从 `weather_latest` 关联天气快照，但**告警规则没有使用天气**，也没有接入预报天气/NAS 流控。

## 四、历史回放示例

以下为历史演示状态，实际运行请检查日志与消费位点。

- Spark Streaming、HBase sink 进程都在运行；
- 但 Kafka `flight-events` 的 offset 已停止增长，回放已结束；
- 所以 MySQL 不再产生新的 KPI/告警，大屏数据时间停在 **2026-11-23 16:24**。

要看到数字和告警继续变化，需要启动回放：

```bash
cd ~/projects/flights/flight-delay-platform
source scripts/env.sh
.venv/bin/python -I collector/flight_replay.py --reset --start-date 2019-01-01 --end-date 2019-01-10 --speedup 1440
```

## 五、当前实现的主要限制

1. **告警是反应式的**：依赖已起飞航班的 `dep_delay`，不是预测。
2. **告警写入约束**：既有表无唯一键，所有写入方都需沿用 KPI 行锁协议。
3. **告警时间语义**：`alert_time` 是窗口起点，不是检测时刻；真正检测时间可看 `created_at`。
4. **告警无跨窗口冷却机制**：同一机场可能连续多分钟重复告警。
5. **天气未参与告警**：只有 KPI 关联了天气字段，规则未使用能见度/风速/降水。
6. **预测未在线化**：ML 模型没有接入流式链路。

## 六、要变成真正的“提前预警”，建议这样改

1. **在线打分**：
   - 用保存的 MLlib/CatBoost/LightGBM 模型，对“未来 2–6 小时计划起飞”的航班实时打分；
   - 写入 `ads_predictions` 或 Kafka `delay-alerts`；
   - 大屏新增“高风险航班预警”，显示预测分和提前量。
2. **告警规则升级**：
   - 当前延误 + 预报天气 + NAS/ground stop + 预测分联合判定；
   - 加唯一键 `(airport, window_start, level)` 和冷却时间，避免重复。
3. **时间语义修正**：
   - `alert_time` 用检测时间，另存 `window_start`；
   - 前端展示“检测于 … / 窗口 …”。
4. **评估指标**：
   - 用提前量（lead time）、Precision@K、Recall@K 衡量预警效果，而不是只看告警条数。

当前版本可以准确描述为：**准实时监控 + 基于实际起飞延误的阈值告警**；还不能称为**预测式提前预警**。