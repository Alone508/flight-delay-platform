# 航班延误监测与预测平台

## 协作约定

- 适用于整个仓库。先看 `git status --short` 和目标模块，保留用户已有改动。沿用现有分层、命名和脚本，仅改需求涉及的内容，避免顺手重构、格式化全库或升级依赖。
- 入口见 `README.md`。环境看 `docs/ENVIRONMENT.md`，监控语义看 `docs/PRED.md`，模型看 `docs/MODEL.md` 和 `docs/第五阶段训练报告.md`。实施计划是设计背景，`docs/RESULTS.md` 是历史验收记录。实际行为以当前代码、DDL 和运行结果为准。
- 变更架构、数据契约、业务口径或启动验证方式时同步更新本文件及相关文档。不要记录密钥、临时 PID 或本次运行的统计值。

## 数据流与业务口径

### 历史回放与实时链路

- 回放和无批次实时事件共享 Flume、Kafka 和 Spark 进程，查询及检查点分开。先读 `docs/PRED.md`。有 run_id 的事件使用 source_time（机场当地计划时间）统计，不能按发送倍速压缩业务窗口，也不要补当前天气。历史天气来自 data/weather/parts 的机场小时 Parquet。
- `collector/flight_replay.py` 原子更新 flight_events.offset，默认续播，--reset 开新批次且保留 Taildir 日志。保留 run_id 与 seq 保证重试幂等。旧偏移文件需显式 --reset。禁止用生产日志和位点做隔离测试。
- `scripts/start-streaming.sh` 检查并按需加载 `sql/replay.sql`。Spark replay 查询使用原 checkpoint 加 _replay，`replay_windows.py` 在同一事务内基于 replay_event 及 replay_kpi 视图重算告警，提交前同步 HBase、Parquet。HBase 机场键增加 run_id 前缀，Parquet 按批次保留快照。不要把多次更新直接相加。
- Dashboard 每 10 秒取 /api/realtime/snapshot，通过 offset 定位批次，统计最近 60 个业务分钟。回放告警至少 5 个有效样本，生命周期按业务时间重算。无新版批次时兼容原实时查询。开发验证用 `.venv/bin/python scripts/test_replay.py`，暂停或完成后用 `.venv/bin/python scripts/verify_replay.py` 对账。

### 采集与无批次实时统计

1. `collector/flight_replay.py` 将历史 CSV 转成逐行 JSON，写入 `data/logs/flight_events.log`。保留原计划时间 source_time，event_time 记录实际 UTC 发送时间。当前航班数据来自历史模拟。
2. `collector/weather_collector.py` 写 weather_events.log 并单独更新 MySQL weather_latest。两个 `flume/*-agent.conf` 用 Taildir 读日志，各自通过两个独立 channel 广播到 Kafka（flight-events、weather-events）和 HDFS（/flight/ods/events、/flight/ods/weather）。合并 channel 会导致两个 sink 竞争消费。
3. `spark/streaming/realtime_kpi.py` 消费 flight-events 的 flight_status。按 event_time 一分钟窗口和始发机场聚合，水印 5 分钟，默认每 10 秒触发。起飞延误 dep_delay ≥ 15 分钟计入延误，有效样本 eligible 仅含未取消且起飞延误有值的航班。departures 为有效数加取消数，准点率和告警比例用 eligible 作分母，空窗口由 API 返回空值。每批查 weather_latest 补充天气，天气缺失时仍可产出 KPI。
4. 平均起飞延误 > 30 分钟或延误占比 > 30% 触发 WARN，超过 60 分钟或 50% 升为 CRITICAL。在同一 MySQL 事务中先 upsert ads_realtime_kpi 锁定机场分钟行，再更新该窗口唯一的当前告警，恢复后标记 RECOVERED。API 仅展示最新分钟仍越界的机场。Spark 还将完整窗口快照写 HBase airport_realtime（m），HDFS /flight/dws/realtime_kpi 仍为追加快照，不能直接累加。
5. `spark/streaming/hbase_sink.py` 是独立 Python 消费者，经 HappyBase/Thrift 9090 只写 flight_detail（info）。每次 poll 成功写入后按分区提交下一位点。重试耗尽退出，修复后沿用原组重启；无已提交位点时从 earliest 读取。其 Kafka 消费组进度与 Spark 的 HDFS /flight/checkpoint/realtime 分开维护。排障时保留 checkpoint、消费位点和 Flume 读取位置。

### 航班级起飞前预警

- 详见 `docs/PRED.md`。保留普通回放语义。预测回放加 --predict，限 2023 年及以后的留出数据。计划事件只能含计划字段、小时计划量、评分前已可判定的同机场起飞统计和已完整结束的天气小时。不可读取本航班实际延误、取消、备降或测试集分数。训练和在线输入必须同口径。
- `spark/batch/fit_preflight.py` 使用 train_preflight.py 的全量特征，按提前量训练。select_preflight.py 只按验证集选权重与阈值，第四阶段产物 preflight-v2.json。第五阶段使用 dynamic_snapshot.py 和 fit_dynamic.py，基线 preflight-v3.1.json。验证 ROC-AUC 和正类 F1 须同时超过基线且召回率至少 60%，逐提前量决定。运行 scripts/verify_dynamic.py 对照回放和 Spark 特征。每次使用新工作目录和版本名，保留 v1 回滚。启动脚本检查 `sql/preflight.sql`，独立 Kafka 消费者 `spark/streaming/preflight.py` 加载 PREFLIGHT_MODEL 或默认文件，数据库提交后再提交消费位点。原有流作业继续仅统计 flight_status。预测模式下 flight_result 才写 HBase 明细。
- 第六阶段 preflight-v3.2.json 是校准策略，依赖 v3.1 权重。统一通过 `load_model` 加载，禁止重复校准。原分保留于 features.raw_score，score 存校准概率。只有预警和高风险计为 warned，比较同版本及时评分，按航班与按时点指标分开。校准与复现见 `docs/第六阶段预警报告.md`。
- 当前默认 preflight-v4.json。第七阶段见 `docs/第七阶段训练报告.md`。仅以上月剔除末三天的 BTS 机号衔接推断本月前序，不能使用目标航班最终机号、前序未发生的实到或完整的未来延误。按当地评分时间截断，离线 0 分钟、在线 120/30 分钟分目录。缺少整组传播输入时使用 v3.2 并按实际版本记账。运行 scripts/test_rotation.py 和 scripts/verify_dynamic.py 加 --rotation 校验。
- 以 run_id、seq 和 horizon 对评分去重，禁止重试时覆盖首次评分时间或版本。120 / 30 分钟各一次，最新有效评分可解除旧预警。结果先到也需关联，计入效果的评分必须早于截止时间和结果。页面及接口按模型版本与预测时点分别报告。风险预警和机场统计告警分开。
- 加载环境并初始化回放和预测表后运行 `.venv/bin/python scripts/test_preflight.py`。服务用 scripts/start-streaming.sh 和 scripts/stop-streaming.sh 管理。部署前端后确认 /api/predictions/realtime 正常，后端重打 JAR 前先停旧 API，避免运行中覆盖包导致类加载失败。

### 离线分析和预测

- `collector/bootstrap_ods.py` 上传原始 CSV 至 /flight/ods/raw/flights 并初始化维度数据。原文件位置见 `data/README.md`。批处理读取原始 CSV，与 Flume 归档的回放事件分开。
- `spark/batch/clean_dwd.py` 校验日期、机场、计划时间等，按日期、航司、航班号、始发地和计划起飞时间去重，写 /flight/dwd/flight 下按 dt 分区的 Parquet。
- `ads_stats.py` 基于未取消且抵达延误有值的航班，按 arr_delay ≥ 15 分钟判定延误，产出航司和机场月榜、五类原因、航线统计和热力图，写 MySQL ADS 和 HDFS DWS。
- `train_model.py` 还要求距离非空。历史小时天气由 `collector/weather_history.py` 准备。使用计划、拥堵、历史统计和天气等特征，v2 的小时量按日期、机场、计划起飞小时计算，含取消计划。目标编码只使用至少早三天的训练标签，v2.1 起始发地天气取上一完整小时，目的地取前一当地日同小时。近期起飞统计只纳入同日计划起飞距评分时刻超过 15 分钟的已知状态。禁止引入本航班实际延误和原因字段。2019–2021 训练、2022 验证、2023 测试。LR/RF/GBT 按验证 AUC 选模，验证延误正类 F1 调阈值。树模型用 setThresholds([1-t, t])，LR 用 setThreshold(t)。f1 保持加权口径，positive_f1 为延误正类。历史模型与 v2 必须分开解释。
- 最佳模型和测试集预测按版本写 /flight/ml/model 和 /flight/dws/predictions。MySQL ads_model_metrics 保存指标，ads_predictions 默认保存风险最高的 5000 条。发布会原子换表并保留旧表，需 CREATE、ALTER、DROP 等权限，验证 AUC 必须严格超过已发布版本和 --min-val-auc。预测页下半部分展示离线结果，航班级预警独立评分。

## 接口与页面

- `api/src/main/java/com/flight/api/` 使用 Spring Boot 2.7.18。controller 接收参数，QueryService 用 JdbcTemplate 参数化查询 MySQL flight_delay。沿用 ApiResponse 的 code、message、data 和全局异常处理。Vue 3 + Vue Router + ECharts 页面在 `web/src/views/`，统一经 `web/src/api.js` 的 Axios 调用，Vite 代理 /api，code 为 0 时解包 data。
- 无新版回放时，KPI 取全表最大 stat_time，趋势从该时间向前回看，停止回放后仍可显示旧数据。Analysis 的机场和航司榜取最新月份。Prediction 读预测和指标。
- Flights 先查 `ads_flight_list.py` 生成的 MySQL 分页索引（默认 2019-01-01 至 01-10，延误筛选用 arr_delay），再按 rowkey 请求 HBaseService。HBase REST 8085 读取整行并解码 Base64 Cell，避免使用 info:*。
- 明细键为 `fl_date|origin|fl_number|crs_dep_time`，时间保留四位，前端 URL 编码。键中没有航司，区别于 DWD 去重键。修改时联查索引、实时 sink、`collector/backfill_hbase_detail.py`、明细接口和验收样例。扩展列表日期需核实 HBase 覆盖范围。
- 字段变更从生产端跟到消费端，检查事件 schema、`sql/mysql_schema.sql`、`sql/hbase_create.hbase`、写入作业、服务查询和页面字段。已有表需单独考虑迁移。

## 本地运行与验证

- 在仓库根执行 `source scripts/env.sh`。脚本依赖本机绝对路径、JDK 8、Python 3.11 的 .venv、Hadoop 3.3.6、HBase 2.5.8、Kafka 3.6.1、Flume 1.11、Spark 3.5.1 和 MySQL 8。保留 Sqoop 1.4.7 的 JDK 兼容性。本地凭据由 scripts/env.local.sh 提供，禁止提交或输出。访问 localhost 时绕过代理。
- 启动顺序为 `scripts/start-all.sh --with-streaming` 再 `scripts/start-app.sh`。前者含基础设施、Flume、Thrift 和两个消费者，默认关闭 YARN。HBase ZK 2181 与 Kafka ZK 2182 分开。后者启动 REST、API 8080 和 Vite 5173。启动服务不会自动回放、采天气或训练。
- 先看 `data/logs/*.out` 和端口，再运行 `scripts/verify_stack.sh`、`scripts/verify_api.sh`。接口检查还依赖预置明细。验证实时写入时按 README 小范围回放，比较前后最新窗口与明细，不能仅看接口成功码。
- 改动统计或模型时，加载环境后执行 `.venv/bin/python scripts/test_correctness.py`，依赖本地 Spark 和可建临时表的 MySQL。只使用临时表与隔离文件，Kafka/HBase 写入用测试替身。
- 后端改动在 api 下执行 `mvn test` 和 `mvn package`。启动脚本仅在 JAR 缺失时构建，已有进程需重启才能加载新包。前端在 web 下执行 `npm run build`，需要浏览器验收时用 Node 20 在根目录执行 `node web/scripts/screenshot.mjs`。
- `scripts/run-batch.sh` 顺序运行清洗、统计、列表和训练，--skip-dwd 仅跳过清洗。批作业会覆盖已有输出，日常启动或轻量检查无需执行。单机内存有限，避免重训练与 YARN、流作业争用资源。
- 按需依次执行 `scripts/stop-app.sh`、`scripts/stop-streaming.sh`、`scripts/stop-all.sh`。不要为无关任务中断已有服务。

## 第八阶段运维约束
- 见 [监控与重训](docs/第八阶段收尾报告.md)。在线模型优先级为 PREFLIGHT_MODEL、data/models/active.json 软链接、内置 v4。保留回滚文件与 v3.2、v3.1 降级依赖。注册目录与状态文件不入库。
- run-batch.sh 结束时检查在线重训。修改发布逻辑须运行 scripts/test_model_ops.py，两个提前量均严格胜过当前基线才能整体切换。不得以回放标签训练或以测试集选模。
- 解释随首次评分保存，旧记录可以为空。监控按运行、实际模型和提前量隔离。修改查询时用 scripts/TestPreflightQuery.java 做回滚事务验证。

## 网页回放和查询
- 启动脚本在 data/logs 生成仅供本机操作者使用的 replay.token。禁止提交、打印或通过 GET 接口返回口令。写操作校验 X-Replay-Token，仅允许固定的预测回放命令。暂停通过关闭子进程标准输入通知采集器，在事件边界保存位点。存量 CLI 任务沿用命令行管理。
- 明细列表按日期、计划时间、rowkey 稳定分页。status 和 info:status 表示到达状态，info:dep_status 表示起飞状态。历史 HBase 记录在读取时兼容，取消优先，延误为空显示未知。保持流式写入与历史回填一致。
- 预测页选定批次后停用跟随轮询，筛选只影响到达结果列表。按计划日期查找覆盖该日的整个批次。模型对比只读现有指标。操作和验收见 docs/PRED.md，桌面回归使用 Node 20 执行 node web/scripts/regression.mjs。
