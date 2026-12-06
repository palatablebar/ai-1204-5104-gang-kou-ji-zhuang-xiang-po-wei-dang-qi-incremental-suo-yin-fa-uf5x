> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 港口集装箱泊位档期增量索引发布与撤船回滚

面向自动化集装箱码头调度场景的纯 Python 3.11 标准库后端引擎，负责将船舶靠泊窗口变更流构造成水深/岸桥/冷箱/小时桶倒排索引段，通过 SQLite WAL 乐观锁世代指针实现原子发布与临时封港撤船回滚，并提供多特征秩融合检索、墓碑清零合并与全量重放对账。

## 核心架构

系统按严格无环依赖（DAG）划分为 7 个物理独立子包（位于 `src/berth_slot_index/`）：

| 编号 | 子包 | 职责 |
| :--- | :--- | :--- |
| M1 | `vessel_delta_ingest` | 船舶靠泊增量事件解析、半开时间窗 `[start, end)` 边界校验、重叠冲突检测与脏数据隔离 |
| M2 | `draft_inverted_seg` | 水深梯级/岸桥/冷箱/货类标签/小时桶倒排索引段构建与顺序无关 SHA-256 摘要计算 |
| M3 | `quay_epoch_catalog` | SQLite WAL 不可变世代快照持久化、CAS 乐观锁活跃指针推进与历史世代回退 |
| M4 | `berth_search_exec` | 数值稳定 BM25+水深适配多特征秩融合检索、单条/批量拼批不变性与空命中保护 |
| M5 | `storm_withdraw_mgr` | 临时封港全世代原子回滚、按泊区/船舶 IMO 定向撤船与 SHA-256 撤单凭证签发 |
| M6 | `tombstone_compactor` | 撤船墓碑过滤、僵尸泊位清零合并与超出保留窗口的过期旧段回收 |
| M7 | `port_replay_verifier` | 发布/回滚全量重放对账、可泊窗口守恒检验、撤单凭证核验与原子 JSON 证据导出 |

核心状态流转路径：

`quay_epoch_catalog` 在 SQLite WAL 事务中推进或回滚活跃世代指针 → `draft_inverted_seg` 与 `tombstone_compactor` 生成与该世代绑定的倒排段并清理撤船墓碑 → `storm_withdraw_mgr` 在封港告警时执行原子回滚并签发防篡改凭证 → `berth_search_exec` 仅读取当前活跃世代执行可泊窗口检索（零僵尸泊位） → `port_replay_verifier` 重算倒排段摘要、核对窗口守恒并原子写入 JSON 审计证据。

## 快速开始

### 1. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI 场景演示

```bash
# 完整发布 -> 增发 -> 封港回滚 -> 定向撤船 -> 墓碑合并 -> 全量重放审计
PYTHONPATH=src python3 -m berth_slot_index.cli demo

# 脏数据去重隔离、时间窗冲突拦截与超深吃水空命中降级保护
PYTHONPATH=src python3 -m berth_slot_index.cli degraded
```

### 3. 运行持久化 CLI 命令

```bash
PYTHONPATH=src python3 -m berth_slot_index.cli --db /tmp/berth.db publish --input sample_data/berth_schedule_normal.json
PYTHONPATH=src python3 -m berth_slot_index.cli --db /tmp/berth.db search --draft 14.5 --cranes 6 --keywords "ulcv reefer"
PYTHONPATH=src python3 -m berth_slot_index.cli --db /tmp/berth.db publish --input sample_data/berth_schedule_delta_storm.json
PYTHONPATH=src python3 -m berth_slot_index.cli --db /tmp/berth.db rollback --storm-notice TYPHOON-01 --target-epoch 1 --voucher-out /tmp/voucher.json
PYTHONPATH=src python3 -m berth_slot_index.cli --db /tmp/berth.db verify --evidence-out /tmp/audit.json
```

### 4. 启动 HTTP API 服务

```bash
PYTHONPATH=src python3 -m berth_slot_index.server --host 127.0.0.1 --port 8000 --db /tmp/berth_srv.db
curl -s http://127.0.0.1:8000/healthz
curl -s http://127.0.0.1:8000/routes
```

### 5. 容器启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18304/healthz
```

## 文档索引

- 契约规范与数据字典：[docs/SPEC.md](docs/SPEC.md)
- 模块边界与工程陷阱登记：[docs/DEPTH.md](docs/DEPTH.md)
- 码头参数配置：[configs/terminal_index_cfg.json](configs/terminal_index_cfg.json)
