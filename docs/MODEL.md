# 延误预测模型报告

> 更完整的训练细节、各版本对比、混淆矩阵、特征重要性与优化方向见 [训练报告.md](训练报告.md)。

## 当前版本

详见[第五阶段训练报告](第五阶段训练报告.md)。校准和分级策略见[第六阶段预警报告](第六阶段预警报告.md)。当前[第七阶段模型](第七阶段训练报告.md)在线默认 preflight-v4，缺少传播输入时回退 v3.2，离线为 GBT v2.3。下文保留历史配置和复现方式。

## 历史在线预警模型 preflight-lr-v1

离线 GBT 所需特征在提前评分时未必可得。在线路径使用独立的 Spark MLlib 二分类逻辑回归，导出数值系数、类别独热权重、截距和阈值到 `spark/models/preflight-lr-v1.json`。未知类别权重为 0。计划特征包括航司、起降机场、起飞小时、星期、月份、距离、计划时长、同机场同小时计划量。天气使用预测前最后一个完整小时的风速、降水及缺失标记。两个提前量共享模型，天气随预测时点更新。详见 [事件和评估](PRED.md)。

训练按航班哈希取约 10% 样本，每架航班构造两行。2019–2021 训练，2022 年至 12 月 27 日验证，按延误正类 F1 调阈值，2023 测试。v1 产物阈值 0.15，测试 ROC-AUC 约 0.6383。训练器用 500 行对照 Spark 与导出系数计算的概率，绝对误差需小于 1e-9。风险分用于排序和分级，未经独立概率校准。

```bash
source scripts/env.sh
spark-submit --master 'local[2]' --driver-memory 1800m spark/batch/train_preflight.py --output spark/models/preflight-lr-v1-replica.json
```

每次使用新文件名，文件名即模型版本。通过环境变量 PREFLIGHT_MODEL 指向版本文件并重启 preflight 消费者，可切回旧文件回滚。建议在新批次开始前切换。历史评分保持原版本和阈值。以上操作独立于 run-batch.sh 和原离线模型。

## v2 训练与评估

- 按日期、机场、计划出发小时统计计划量，在取消和标签过滤之前计算。目的地字段统计该小时出发且飞往该地的航班，不代表预计抵达量。
- 目标编码只累计训练期中至少早三天的标签，平滑先验固定为 0.18。机场与航司的滚动延误率取三天前，允许使用预测当时已知的历史结果。天气取前一当地日同小时。前序起飞延误只计入计划小时开始后 120 分钟内已起飞的航班，窗口为同日早 2–4 小时。滞后是离线可用性假设，原始数据没有完整的消息到达时间。
- 验证集按延误正类 F1 选阈值 t，LR 设置单阈值，RF / GBT 设置类别阈值 [1−t, t]。验证、测试、保存模型和导出标签使用同一模型。按验证 AUC 选模，页面跟随预测记录的版本。
- 兼容旧表，f1 为加权 F1，API 根据正类精确率和召回率返回 positive_f1。旧版树模型记录的搜索阈值没有应用到模型。历史结果不能归因于所记录的调优阈值，也不能代表 v2。全量重训会替换 ads_predictions，发布前应核对版本与测试结果。

## 历史版本数据与切分

- 数据源：`flights_sample_3m.csv`（3,000,000 行）；DWD 清洗后 **2,999,864** 行。
- 标签：`ARR_DELAY >= 15` 分钟 → `label=1`；仅保留 `CANCELLED=0` 且 `ARR_DELAY` 非空。
- 时间切分（避免随机切分泄漏）：
  - 训练：2019-01-01 ~ 2021-12-31（1,791,569 行）
  - 验证：2022 全年（667,726 行）
  - 测试：2023-01-01 ~ 2023-08-31（454,373 行）
- 模型选择只看**验证集 AUC**，测试集用于最终报告。

## 特征（全部起飞前可得）

| 类别 | 特征 |
|---|---|
| 类别 | `airline_code`, `origin`, `dest`, `month`, `day_of_week` |
| 数值 | `dep_hour`, `distance`, `crs_elapsed_time`, `is_weekend`, `is_holiday`（美国主要节假日） |
| 拥堵 | `origin_hour_traffic`, `dest_hour_traffic`（同机场同小时计划航班数） |
| 目标编码（仅训练集） | `airline_rate`, `origin_rate`, `dest_rate`, `route_rate`, `airline_origin_rate`, `airline_month_rate`, `origin_month_rate`, `airline_route_rate`, `origin_dow_hour_rate`（alpha=20~50 平滑） |
| 时间序列（仅历史信息） | `origin_prev_day_rate`, `airline_prev_day_rate`（前一日的延误率）；`origin_prev_dep_delay`（同机场前 2–4 小时航班的平均起飞延误） |
| 天气（Open-Meteo 历史，起降机场） | `visib`, `wind`, `precip`, `flight_category`（VFR/MVFR/IFR/LIFR → 0-3） |

**严格排除**：`DEP_DELAY, ARR_DELAY, DEP_TIME, ARR_TIME, TAXI_OUT, TAXI_IN, WHEELS_OFF, WHEELS_ON, AIR_TIME, ELAPSED_TIME, DELAY_DUE_*`。
目标编码只在训练集计算，验证/测试使用训练集统计量；未见类别回退到全局延误率。
时间序列特征只使用预测时刻之前已完成的航班：前一日延误率用前一天标签；前序延误只用同机场 2–4 小时前计划起飞的航班，避免同时刻信息泄漏。

## 模型与结果

Pipeline：`StringIndexer → OneHotEncoder → VectorAssembler`；LR 额外 `StandardScaler`。
RF/GBT 在训练集 40% 样本（718,556 行）上训练以控制单机耗时；LR 使用全量训练集。

| 模型 | 验证 AUC | 测试 AUC | Accuracy | F1 | Precision | Recall | 阈值 |
|---|---:|---:|---:|---:|---:|---:|---:|
| LogisticRegression | 0.6386 | 0.6359 | 0.7711 | 0.6724 | — | — | 0.50 |
| RandomForest | 0.6075 | 0.6054 | 0.7698 | 0.6696 | — | — | 0.50 |
| GBT（基线阈值） | 0.6499 | 0.6516 | 0.7711 | 0.6776 | 0.6057 | 0.0174 | 0.50 |
| GBT（阈值调优 + 起降天气/月度编码） | 0.6535 | 0.6563 | 0.7716 | 0.6810 | 0.5943 | 0.0253 | 0.14 |
| **GBT（+时序/交互编码，最新）** | **0.6779** | **0.6790** | 0.7753 | 0.7100 | 0.5656 | 0.1038 | 0.17 |

> 旧版 GBT 的预测使用默认分类阈值。表中 0.14、0.17 等为当次验证集搜索值。

## 特征重要性（最新 GBT，Top 10）

1. `origin_dow_hour_rate`（机场×星期×小时历史延误率，0.198）
2. `airline_route_rate`（航司×航线历史延误率，0.121）
3. `airline_prev_day_rate`（航司前一日延误率，0.104）
4. `origin_prev_dep_delay`（同机场前 2–4 小时平均起飞延误，0.076）
5. `dest_precip`（到达机场降水，0.074）
6. `weather_precip`（起飞机场降水，0.072）
7. `origin_hour_traffic`（机场小时计划量，0.067）
8. `origin_prev_day_rate`（机场前一日延误率，0.065）
9. `origin_rate`（机场历史延误率，0.053）
10. `origin_month_rate`（机场×月，0.046）

> 新增的时序/交互编码占据了重要性前四名，是 AUC 从 0.6563 提升到 0.6790 的主要原因。

## 结论与局限

- 仅用起飞前可得信息时，测试 AUC **0.6790**，超过计划的基线目标 0.65；加入时序/交互特征后仍未达到 0.72。
- 主要瓶颈：最有力的信号（实际起飞延误、前序航班周转、NAS 流量控制）在计划起飞时不可得；数据集缺少尾号，无法构造“同一架飞机前一段延误”。
- 后续可增强：引入 FAA/NAS 流量通告、机场跑道构型、天气预报而非实况、同日同航司前序航班延误等。
- 复现：`scripts/run-batch.sh`，或
  `spark-submit --master 'local[4]' --driver-memory 2g spark/batch/train_model.py --models lr,rf,gbt --tree-sample 0.4`

在线模型的自动重训、双提前量发布门槛与验证数据见[第八阶段报告](第八阶段收尾报告.md)。独立执行 fit_rotation.py 默认比较 v4，复现第七阶段需显式指定 `--baseline spark/models/preflight-v3.2.json`。
