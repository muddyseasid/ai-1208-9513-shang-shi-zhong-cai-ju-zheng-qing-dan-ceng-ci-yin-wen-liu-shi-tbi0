# 举证引文流协议与接口规范 (`SPEC.md`)

## 1. 举证引文流线缆语法

系统解析以 UTF-8 编码为主的增量文本字节流，流首允许出现可选 UTF-8 BOM（`\xef\xbb\xbf`，支持跨字节块拆分），BOM 剥离后不计入逻辑字符偏移（首个正文字符的代码点偏移恒为 `0`）。

### 1.1 基础词法记号

| 语法形式 | 词法类别 | 说明与兼容别名 |
|---|---|---|
| `[P12]` / `[P12:4]` | 页码锚点 | 页号（正整数）及可选行号；兼容历史格式 `[PG:12]`、`[p.12]` |
| `§1.2` / `§2.1.3` | 条款节号 | 层次目录路径，使用 `.` 分隔多层编号 |
| `@case <案号> rev=<版本>` | 案卷指令 | 流内声明案号与预期举证修订号 |
| `@reset` / `@sync` / `\x1e` | 重置与同步点 | 重置页码单调基线或显式分隔记录用于异常重同步 |
| `{<类型>:<编号> [属性...] «引文体»}` | 结构化引文块 | 支持嵌套花括号子块、`«...»` 及 `《...》` 嵌套引文 |

### 1.2 引文块类型与字段演化映射

| 标准类型 | 兼容别名 | 裁决模式 | 说明 |
|---|---|---|---|
| `exhibit` | `ev`, `exh` | 顶层早吐 / 组内缓冲 | 单项事实证据条目，如 `{exhibit:E-01 pages=12-13 «供货合同正文»}` |
| `xref` | `ref`, `crossref` | 缓冲整组校验 | 跨页交叉引用，编号支持 `E-01->E-04` 多目标形式 |
| `rebuttal` | `reb`, `obj` | 缓冲整组校验 | 质证反驳意见，须包含明确引证理由与合法关联证据 |
| `bundle` | `group`, `grp` | 缓冲整组校验 | 复合证据组容器，内部可嵌套多层子证据、交叉引用与反驳块 |

支持的属性键及其兼容映射：

- `pages`（别名 `pg`）：引证页码或闭区间，如 `12`、`12-15`
- `party`（别名 `submitter`）：举证或质证方标识，如 `claimant`、`respondent`、`tribunal`
- `idem`（别名 `req_id`）：外部提交幂等键
- `ref`（别名 `doc`）：附加引用证据编号，多个编号可用 `,` 分隔
- `weight`：证明力等级（`primary`、`secondary`、`corroborative`）

### 1.3 转义与嵌套规则

- 在 `«...»` 或 `《...》` 引文体内，反斜杠 `\` 用于转义紧随其后的单个特殊字符（`\\`、`\»`、`\》`、`\{`、`\}`），即使 `\` 与被转义字符落入不同分块仍按同一转义对处理。
- 引文体内允许再次嵌套同类型或异类型配对引文符号（如 `«主合同《附件一》第3条»`），以及完整的 `{...}` 子引文块。
- 嵌套深度由花括号与引文嵌套层数累加计算，默认最大深度为 `6`；超深嵌套、未闭合引文或配对错位均转入隔离库并触发同步恢复。

## 2. 双锚点与校验不变量

每个解析生成的索引节点均携带精确锚点：

- `byte_start` / `byte_end`：剥离流首 BOM 后的逻辑 UTF-8 字节偏移半开区间 `[byte_start, byte_end)`。
- `char_start` / `char_end`：Unicode 代码点半开区间 `[char_start, char_end)`；组合附加字符计入代码点索引并同步维护字素簇计数。
- `page_start` / `page_end`：节点开启与闭合时对应的有效页码锚点。

校验规则：

1. **证据编号有效性**：主编号与全部交叉引用目标编号均须在案卷当前修订版的证据注册表中存在，且状态为 `valid`（拦截 `revoked`、`withdrawn`、`superseded` 及未登记编号）。
2. **页码单调性与越界核验**：同一节段或证据组内页码锚点不得无故向后倒跳；节点声明或关联的页码须落在对应注册证据的 `[page_min, page_max]` 范围内。
3. **版本一致与乐观锁**：更新修订版须匹配 `expected_current_revision`；提交索引节点须保证会话绑定版本等于案卷当前激活版本。

## 3. CLI 与 HTTP 契约

### 3.1 CLI 子命令

所有命令默认从环境变量 `DATA_DIR` 或系统临时目录派生持久化目录，不在源码目录内写入运行文件：

- `python3 -m arbitration_exhibit_nlp.cli demo [--data-dir PATH]`
- `python3 -m arbitration_exhibit_nlp.cli bench [--items 600] [--data-dir PATH]`
- `python3 -m arbitration_exhibit_nlp.cli fuzz [--seed 42] [--iterations 40] [--data-dir PATH]`
- `python3 -m arbitration_exhibit_nlp.cli serve [--host 0.0.0.0] [--port 8000] [--data-dir PATH]`

### 3.2 HTTP 端点

- `GET /healthz` -> `200 {"ok": true, "service": "arbitration_exhibit_nlp", ...}`
- `GET /routes` -> `200 {"ok": true, "routes": [...]}`
- `POST /api/v1/revisions` -> 发布/升级修订版本，版本冲突返回 `409`
- `POST /api/v1/revisions/rollback` -> 回滚至历史版本并隔离旧会话未闭引文
- `POST /api/v1/streams/ingest` -> 接受 UTF-8 文本或分块 Base64 字节数组并执行增量解析与落盘
- `GET /api/v1/dockets/{docket_id}/tree` -> 返回已提交的质证索引树及锚点摘要
- `GET /api/v1/dockets/{docket_id}/quarantine` -> 返回隔离区异常引文明细
