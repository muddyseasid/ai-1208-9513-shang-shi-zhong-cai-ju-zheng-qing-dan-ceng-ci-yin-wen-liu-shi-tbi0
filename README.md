> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 商事仲裁举证清单层次引文流式解析与页码锚点对齐 (`arbitration_exhibit_nlp`)

面向商事仲裁庭审与举证质证场景的流式自然语言结构解析与索引引擎，仅使用 Python 3.11 标准库实现。系统接收包含页码锚点、条款节号与多层嵌套证据引文的连续字节流，精确还原原文字符/页码双锚点，校验证据编号有效性并构建可追溯、可回放的质证索引树。

## 核心能力

- **跨块 UTF-8 增量解码与双锚点追踪**：逐字节状态机处理 BOM、多字节法律符号（`§`、`«`、`»`、`《`、`》`）、汉字、组合附加符与四字节字符的任意拆块，支持非法续接字节恢复与混合编码回退，精确记录字节与代码点双偏移。
- **任意切分等价词法与层次状态机**：无论是单字节流式输入、随机块长流式输入还是整段输入，均产出逐字段一致的标记序列与嵌套索引树；内置嵌套深度上限、格式演进别名映射与异常同步恢复。
- **页码单调性与举证版本核验**：基于 SQLite WAL 持久化案卷修订版本与有效证据清单，核验页码单调递增、引证页码范围与作废/撤回证据拦截；补充举证升版或回滚时自动隔离旧版未闭合引文。
- **叶子早吐与跨页整组缓冲裁决**：顶层叶子证据节点经校验通过后增量早吐落盘，跨页交叉引用、反驳段与复合证据组完整缓冲核验通过后再原子提交，异常片段局部隔离至隔离库而不破坏同流后续引文。

## 目录结构

```text
.
├── config/defaults.json              # 默认流式缓冲、深度与校验阈值配置
├── docs/DESIGN.md                    # 系统架构与模块边界设计说明
├── docs/SPEC.md                      # 举证引文流语法、状态机与接口契约
├── src/arbitration_exhibit_nlp/
│   ├── docket_stream_intake/         # 案号流接入、会话隔离与有界缓冲
│   ├── utf8_anchor_tracker/          # 增量 UTF-8 解码与代码点偏移追踪
│   ├── nested_quote_lexer/           # 多层书名号/花括号/页码标签词法切分
│   ├── exhibit_tree_fsm/             # 案件目录/证据组/子引文树形状态机
│   ├── anchor_consistency_guard/     # 页码单调、证据存在性与版本规则核验
│   ├── tree_emit_arbiter/            # 叶子早吐与整组缓冲提交裁决
│   ├── unclosed_cite_vault/          # 异常引文隔离库与流同步恢复
│   ├── arbitration_wal_store/        # SQLite WAL 案卷修订链与幂等索引库
│   ├── coordinator.py                # 端到端流式管线编排器
│   ├── cli.py                        # 命令行入口（demo / bench / fuzz / serve）
│   └── http_api.py                   # 标准库 HTTP 服务与质证查询接口
└── tests/                            # 各子系统独立单元测试与 CLI/HTTP 集成测试
```

## 快速运行

要求 Python 3.11+（零第三方依赖）：

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行端到端仲裁举证流演示
PYTHONPATH=src python3 -m arbitration_exhibit_nlp.cli demo

# 运行吞吐、P95 时延与峰值内存基准测试
PYTHONPATH=src python3 -m arbitration_exhibit_nlp.cli bench --items 600

# 运行随机切分等价、畸形字节与换版截断模糊验证
PYTHONPATH=src python3 -m arbitration_exhibit_nlp.cli fuzz --seed 42 --iterations 40

# 启动 HTTP API 服务（默认 0.0.0.0:8000）
PYTHONPATH=src python3 -m arbitration_exhibit_nlp.cli serve --host 127.0.0.1 --port 8000
```

## 容器部署

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18342/healthz
curl -s http://127.0.0.1:18342/routes
docker compose down --remove-orphans
```

## HTTP 接口概览

| 方法与路径 | 说明 |
|---|---|
| `GET /healthz` | 服务健康检查与数据库状态 |
| `GET /routes` | 列出所有可用 HTTP 路由 |
| `POST /api/v1/revisions` | 发布或升级案号举证修订版本与有效证据清单（支持乐观锁） |
| `POST /api/v1/revisions/rollback` | 回滚案号至历史举证修订版本并隔离未闭合旧版会话 |
| `POST /api/v1/streams/ingest` | 提交分块或完整举证引文流并返回索引树与隔离明细 |
| `GET /api/v1/dockets/<docket_id>/tree` | 查询指定案号已落盘的质证索引树 |
| `GET /api/v1/dockets/<docket_id>/quarantine` | 查询指定案号被隔离的异常或未闭合引文记录 |
