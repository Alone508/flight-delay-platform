# data/

- `raw/flights_sample_3m.csv` 是指向 `~/projects/flights/flights_sample_3m.csv` 的符号链接（不复制）。
- 规模：3,000,000 数据行 + 表头，32 列，586 MB。
- SHA256：`66c338ff6c99db352ceee1af0d3e41329cf466c1c203abee52aec1dc56fe7dc4`
- 来源：Kaggle *Flight Delay and Cancellation Dataset 2019–2023*（`flights_sample_3m.csv`）。
- `logs/` 用于回放器/采集器的本地日志（后续步骤）。

## BTS 周转数据

[美国交通统计局月表](https://transtats.bts.gov/PREZIP/)中的 On_Time_Reporting_Carrier_On_Time_Performance_1987_present，2018 年 12 月至 2023 年 8 月。首月只供历史衔接与跨月窗口使用。运行 `collector/rotation.py` 按需下载并校验 ZIP，已有文件会复用。详见[第七阶段报告](../docs/第七阶段训练报告.md)。

- `data/rotation/raw` 保存原始 ZIP，`schedule` 保存选取的计划和实际字段，均为历史离线数据，不允许把实际执飞机号或目标结果直接发送给消费者。
- `data/rotation/features/{120,30,0}` 按月份保存各提前量的派生输入。0 仅供离线模型，不能用于提前预警。所有缓存均不入 Git，本机约占 2 GB。更换数据源时使用新目录重建。

BTS 月表解析成功后可清理对应下载压缩包。保留 rotation 下的月度 Parquet 缓存和各提前量传播特征，缓存缺失时需重新获取原始月表。models 下保存本机自动重训状态、活动链接与版本文件，清理前检查链接目标和回滚依赖。
