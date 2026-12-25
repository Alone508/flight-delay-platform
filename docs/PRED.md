# 回放监测与阈值告警

## 航班级起飞前预测

运行 `scripts/demo.sh` 可体验完整流程。只启动服务时执行 `scripts/start-all.sh --with-streaming` 和 `scripts/start-app.sh`。日志为 data/logs/preflight.out。没有计划数据时不生成预警。

### 事件与时间

- `--predict` 在普通回放上增加计划和到达结果，使用 2023 年起的数据。每架航班按计划时间前 120、30 分钟发送两条 flight_plan。只使用计划数据、同机场同小时计划量、评分前已知的近期起飞统计及各预测时点前最近三个完整小时的始发地天气，缺失时使用缺失标记。历史观测可用时间为回放假设，真实供应方需保证该小时数据当时已发布。
- flight_status 仍按原规则在计划起飞时发送，作为统计事件和预警截止标记，不含到达延误。flight_result 在计划起飞时间加计划耗时、再加实际到达延误时发出（至少 1 分钟，取消则随起飞标记发出）。这是模拟的结果可用时间，按始发地时钟表示。最后一架起飞后仍需等待结果。统计进度按起飞事件计，续播位置按所有事件计。
- 评分消息走现有 Flume → Kafka flight-events。preflight-v1 独立消费组加载 preflight-v4 及其回退依赖（v3.2 策略和 v3.1 权重），按提前量使用导出的 LightGBM 树，无需等待 10 秒 Spark 统计微批。MySQL preflight_score 按 run_id、seq、horizon 保留首条评分和输入特征。preflight_outcome 独立接收起飞和结果，允许乱序。preflight_evaluation 关联二者。HBase 明细在结果事件到达后写入。
- `GET /api/predictions/realtime` 读取当前预测回放，否则读取 live。可用 `?live=true` 强制读取外部计划。默认回放读取 flight_events.offset。大屏与预测页每 3 秒刷新，预警在页面内展示，不外发消息。
- 评分时间以数据库 UTC 时钟为准。回放截止时间按计划消息发送时刻加名义提前量除以倍速估算，并取实际发送的起飞标记和到达结果中最早的时间。评分逾期不发预警，不计入效果。页面报告评分时的业务分钟提前量，非浏览器收到通知的提前量。暂停期间已发出的截止时钟仍在走，过快或长时间暂停可能使预警过期。
- 风险分大于验证阈值为预警，v2 至 v3.1 使用各时点验证分数的第 90 百分位划分高风险，旧记录缺少分级阈值时使用两倍预警阈值（展示分级，未经运营校准）。同一航班只显示最新及时评分，降级可解除预警，截止或出结果后移出。效果按模型版本和提前量分组，正类为到达延误至少 15 分钟。取消、备降、到达延误缺失及迟到评分排除。精确率为命中数除以可评估预警数，召回率为命中数除以实际延误数。无分母时显示空值。

### v3.2 分级与变化追踪

- 评分使用航班当地计划起飞月份校准。正常、关注、预警、高风险按 15%、分时点阈值（120 分钟 19.99%，30 分钟 20.15%）、40% 严格大于依次划分。关注仅展示，预警总数含高风险。判断使用未舍入概率，鼠标悬停可查看原分。
- upcoming 和 results 返回 risk、previous_score、transition_type、raw_score。同批次同航班同版本才可比较。只有一次及时评分显示首次评分。跨过预警线优先标新增或解除，其他变化显示升级、降级、持续预警或等级不变。迟到评分不覆盖及时评分。保留旧记录的阈值与分级。
- flights 按版本和航班去重，任一及时评分触发即视为预警，首次提前量取有效预警中最大的业务提前分钟数。误报、漏报、高风险精确率和平均首次提前量只计有效结果。变化计数只要求两次及时评分，可包含尚无结果的航班。metrics 仍按时点统计，新增 Brier 分数。详情见[第六阶段预警报告](第六阶段预警报告.md)。

### 航班传播特征

v4 沿用四档预警与变化追踪。提前 120 / 30 分钟的预警线分别为 18.54% 和 18.38%，关注和高风险线保持 15% 和 40%。

使用预测回放时，flight_replay.py 自动读取 data/rotation/features 下 120 和 30 两个分区，可用 --rotation-dir 指向其他快照。用日期、航司、航班号、起降机场及四位计划起飞时间匹配。只在 flight_plan 上添加 rotation。该对象仅含 as_of（须与 source_time 完全相同）及以下数值。

- fleet_volume、fleet_late、fleet_backlog、fleet_delay 对应同机场同航司的近期计划起飞数、平滑延误率、待起飞比例、截至评分已累积的延误均值。
- inbound_volume、inbound_late、inbound_pressure、inbound_tight 对应进港量、预计延误率、周转缺口均值和周转紧张比例。
- link_confidence、turn_minutes、incoming_delay、turn_pressure、incoming_arrived 对应历史衔接频率平滑值、计划周转分钟、已知或估计延误分钟、周转缺口分钟、是否已到达。无法可靠关联时这五项取零。

外部接入没有同口径数据时省略整个 rotation，使用 v3.2。提供时必须完整且时间一致，消费者仅接受白名单数值。生产者负责保证状态在当时已发布。详见[数据构建与限制](第七阶段训练报告.md)。

### 外部计划接入

系统自带历史模拟生产者。实时源需另行对接，在同一主题发送 JSON。省略 run_id 使用 live，seq 为供应方分配的全局唯一正整数，同一航班的所有消息共用。event_time 使用带偏移的 UTC 时间，source_time 和 scheduled_time 均为机场当地时间，departure_utc 是实际计划起飞 UTC 截止时间。下例仅说明格式：

```json
{"event_type":"flight_plan","seq":101,"event_time":"2027-01-02T13:00:00Z","source_time":"2027-01-02T08:00:00","scheduled_time":"2027-01-02T10:00:00","departure_utc":"2027-01-02T15:00:00Z","lead":120,"flight":{"airline":"AA","fl_number":123,"origin":"JFK","dest":"LAX","distance":2475,"scheduled":12,"crs_elapsed_time":375},"weather_at":"2027-01-02T07:00:00","weather":{"wind":8,"precip":0}}
```

v2 及以上版本可在计划事件顶层提供 `"recent":{"count":10,"late":2}`。只统计同一始发地、同一计划起飞日、计划起飞落在 [评分时刻−195 分钟, 评分时刻−15 分钟) 的非取消且状态已知航班。late 为其中起飞延误至少 15 分钟的架数，缺失统计按零架和平滑先验 0.18 处理。不得传入本航班结果。

v3.1 在 recent 中增加 `"30":[3,1],"60":[5,1],"360":[18,4],"severe":[9,1]`。数组依次是有效数与延误数。前三项沿用 15 分钟延误口径，窗口分别长 30、60、360 分钟，右端点均为评分前 15 分钟且不包含。severe 仅统计 [评分前 240 分钟, 评分前 60 分钟) 内计划起飞且状态已知的同日同机场样本，延误至少 60 分钟计入分子。空窗口按平滑先验处理。历史航司和航线统计随模型导出，无需在事件中提供。

weather 在原字段上增加 temp（摄氏度）、rain_3h（截至 weather_at 所代表小时的最近三个完整小时累计降水，毫米）、wind_change（该小时风速减去两小时前风速，节）。缺失时气温填 −99，累计雨量和风速变化默认 0。外部接入应补齐新增字段，否则历史测试结果不适用于该源。

第二次更新使用 lead=30 和对应的时间、天气。距离为英里，时长为分钟，scheduled 为始发机场该计划小时内计划架数，风速为节，降水为毫米。无可用天气时传 null。flight_status 和 flight_result 需带 forecast=true、seq、event_time、flight，保留原 flight_status 航班键和字段，结果另含 arr_delay、cancelled、diverted。不要将旧版航班号直接用作 seq。消费失败时先检查日志及事件格式，恢复后使用原消费组重试。实际接入需保证消息格式、时钟和来源可信。

### 验收记录

v2 与 v1 的同日对照见[第四阶段训练报告](第四阶段训练报告.md)。以下为 v1 历史记录。

2023-01-01 独立 Kafka 主题回放，1200 倍速，1,584 架航班、6,336 条事件，额外重复投递 64 条。两次共 3,168 条评分均早于起飞标记和到达结果。每个时点有 1,553 个可评估结果，其中实际延误 398 架。120 分钟命中 241/755 次有效预警，30 分钟命中 237/752。该日样本不能代表生产表现，尤其需关注误报。回放完成后用 scripts/verify_replay.py 核对评分、结果和统计窗口。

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

### 2. 航班级预测与机场统计分开

上述阈值告警表示已发生的机场起飞异常。航班级预警由独立消费者对计划事件评分。历史 `train_model.py` 产生的 ads_predictions 仍只用于离线对比。

### 实时模型监控
`GET /api/predictions/realtime` 增加 health 数组与 retraining 状态。upcoming 和 results 中的 explanation 是可空 JSON 字符串，数组项 group 表示特征组，delta 乘 100 为概率差（百分点）。历史记录缺失解释时无需补写。窗口与解释定义见[第八阶段报告](第八阶段收尾报告.md)。

## 网页回放与批次复核

1. 先运行 `scripts/start-all.sh --with-streaming` 和 `scripts/start-app.sh`。在本机打开大屏并展开预测回放控制。口令保存在权限为 600 的 `data/logs/replay.token`，关闭控制面板会清空输入框。避免通过公共网络传送口令。
2. 选择 2023 年 1 至 8 月中的一天，确认后创建新的预测批次。GET /api/replay 查询采集进程状态，POST /api/replay/start、pause、resume 需要 X-Replay-Token。采集器加载 CSV 和天气期间可能尚未切换大屏。进程日志见 data/logs/web-replay.out。网页复用同一个日志、独占文件锁和位点，不能接管 CLI 批次或覆盖未完成任务。
3. 暂停在完整事件之间生效，续播保留 run_id、游标与输入一致性校验。关闭网页不会暂停进程。暂停时间会消耗已发计划的评分时限。建议使用 120×，720× 下 30 分钟预警只有 2.5 秒处理时间。迟到样本不参与命中评估。起飞状态发送达到 100% 后，仍可能有跨日到达结果等待发送。
4. 预测页通过 GET /api/predictions/runs 按计划日期范围查找批次。选择后展示整个批次的快照，可手动刷新。GET /api/predictions/realtime 支持 run、page 和 outcome（all、hit、false、miss）。结果按到达时间倒序，每页 20 条，过滤不改变上方汇总。清空日期并选择“跟随大屏”恢复自动刷新。
5. 离线模型选择器读取已保存的验证 AUC、测试 ROC-AUC、PR-AUC、精确率、召回率和正类 F1。对比值减基准值为差值，原始指标缺失时显示横线。旧版阈值实现不同，不能用跨口径差值决定发布。

### 桌面回归

加载 scripts/env.sh 后执行 `scripts/verify_api.sh`。完成预测回放且消费者追平后执行 `.venv/bin/python scripts/verify_replay.py`。需要同时核对 HDFS 时将对应 run_id 分区下载到临时目录，再以 --parquet 指定分区的父目录。

使用 Node 20 运行 `node web/scripts/regression.mjs`。该只读浏览器测试依赖默认 2019 年 1 月明细样例、至少三个离线模型和最近一个含命中、漏报、误报且超过 20 条结果的预测批次。覆盖慢请求覆盖、异常重试、缺失状态、图表隔离、批次筛选、版本对比及页面卸载。另运行 `node web/scripts/screenshot.mjs` 检查正常页面控制台。
