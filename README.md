# 华中师范大学 Agentic 知识库数据层流水线

本项目负责华中师范大学 Agent 知识库的**官网数据采集与全流程自动化数据层生产**，将原始抓取数据库 `pilot.sqlite3` 一键加工为下游存储/检索层（ES / 向量库 / Reranker）与 Agent 工具层可直接消费的**自包含交付包**。

---

## 一、全流程自动化架构

```text
pilot.sqlite3 (ccnu_web_pilot.py 采集入库)
   │
   ▼  [Stage 0a] 冻结只读网页快照 (01_snapshot/)
   ▼  [Stage 0b] 网页质量初筛闸门 (02_quality/) ── 剔除壳页/空页/重复副本，保留可修复页
   ▼  [Stage 0.5] 附件补救与视觉 OCR (cache/rescued_attachments.jsonl) ── ZIP/RAR/PPT 解压 + 扫描 PDF/图片 `qwen-vl-ocr` 增量缓存
   ▼  [Stage 1 / M1] 清洗修复 + 分页合并 + 附件双向关联 + 版本链 + 四池分层 + 上下文切块 (03_m1/)
   ▼  [Stage 2 / M2] 共享缓存增量去重 + 智能云端/本地语义精加工 + 超时自愈补跑 (04_m2/ & cache/)
   ▼  [Stage 3 / M3] 60题黄金评测集 + SHA-256 严格验收 + 审计报告 + 原子发布 (05_delivery/ & LATEST.json)
```

### 核心自动化特性
- **一条命令端到端跑完**：[ccnu_kb_pipeline.py](tools/ccnu_kb_pipeline.py) 统一编排全部阶段，配置集中在 [configs/kb_pipeline.json](configs/kb_pipeline.json)。
- **跨版本共享增量缓存**：`data/ccnu_kb/cache/enrichments.jsonl` 按 `(doc_id, content_hash)` 与 `content_hash` 双重去重；每次新入库附件或网页只为真正新增的内容调用模型，历史文档零重复计费。
- **M2 后端智能路由（`m2_backend="auto"`）**：
  - 待增量文档 `== 0`：秒级跳过云端调用；
  - 待增量文档 `<= 2500`：自动走百炼并发实时 API（无需等 Batch 排队，约 2–4 分钟）；
  - 待增量文档 `> 2500`：自动走**阿里云百炼 5 折 Batch API**（自动分片、上传、轮询、下载），结束后自动低并发捞回偶发 500 超时单条。
- **阶段级断点续跑**：每完成一个阶段即落盘 `pipeline_state.json`，中断后 `--resume <release_dir>` 自动接着跑；支持 `--wait-for-crawl` 在后台采集进程退出后再自动启动构建。
- **原子发布与严格验收**：只有全部 SHA-256、文档/切块计数、权限字段和切块长度边界检查通过后，才会原子替换 `data/ccnu_kb/LATEST.json`。

---

## 二、快速上手（uv 依赖管理 + 一键运行）

### 1. 安装依赖（统一使用 `uv` 管理 Python 虚拟环境与锁文件）
```powershell
# 安装核心运行依赖（数据层流水线、附件解析、扫描 PDF 渲染与云端 OCR）
uv sync

# 若需上传/拉取魔搭（ModelScope）私有数据集，安装 hub 扩展组：
uv sync --extra hub

# 若还需运行旧版主题聚类脚本（tools/ccnu_web_topics.py），附带安装 topics 扩展组：
uv sync --extra topics
```

### 1.5 数据包分发与拉取（魔搭社区 ModelScope 私有数据集）
> 大体积数据包（341 MB 交付包 / 5.79 GB 原件与缓存包）**不进入 Git 仓库**，统一托管在魔搭社区 **私有数据集（PRIVATE）**，国内满速下载且不占飞书云盘额度。

```powershell
# 1. 在 .env 中填入 MODELSCOPE_API_TOKEN=...（获取地址：https://modelscope.cn/my/myaccesstoken）

# 2. 维护者一键上传（默认创建私有数据集，自动算 SHA-256 并写入清单；网络不稳可加 --max-part-mb 1900）
uv run --extra hub python -X utf8 tools\ccnu_kb_modelscope.py upload --repo-id <你的命名空间>/ccnu-kb-data --scope all

# 3. 下游存储/检索队友一键拉取并解压交付包（仅下 341 MB，自动校验 SHA-256 并修正本机 LATEST.json 路径）
uv run --extra hub python -X utf8 tools\ccnu_kb_modelscope.py download --repo-id <你的命名空间>/ccnu-kb-data --scope delivery --extract

# 4. 需查看原版 PDF/Word/HTML 或零成本复跑全流水线时，拉取全量包（含 pilot.sqlite3 与 M2/OCR 缓存）
uv run --extra hub python -X utf8 tools\ccnu_kb_modelscope.py download --repo-id <你的命名空间>/ccnu-kb-data --scope all --extract
```

### 2. 配置密钥（推荐写入 `.env` 或临时环境变量，勿写入代码）
```powershell
Copy-Item .env.example .env
# 在 .env 中填入 DASHSCOPE_API_KEY=...，或在当前终端设置：
$env:DASHSCOPE_API_KEY = "你的百炼APIKey"
```

### 3. 一键全流程自动化运行
> 提示：使用 `uv run` 会自动激活受 `pyproject.toml` 与 `uv.lock` 锁定的项目 `.venv`（含 `pymupdf` 等全部依赖），无需手动激活虚拟环境。

```powershell
# 校验配置与 .env 密钥加载（不执行写入，绝不打印密钥值）
uv run python -X utf8 tools\ccnu_kb_pipeline.py run --config configs\kb_pipeline.json --dry-run

# 标准增量构建（读取最新 SQLite -> 快照 -> 初筛 -> 附件补救/OCR -> M1 -> 增量 M2 -> M3 验收发布）
uv run python -X utf8 -u tools\ccnu_kb_pipeline.py run --config configs\kb_pipeline.json

# 若后台正在运行 ccnu_web_pilot.py 采集，自动等待采集结束后无缝开跑
uv run python -X utf8 -u tools\ccnu_kb_pipeline.py run --config configs\kb_pipeline.json --wait-for-crawl

# 定时任务全无人值守模式（先自动增量采附件，再跑全流水线）
uv run python -X utf8 -u tools\ccnu_kb_pipeline.py run --config configs\kb_pipeline.json --run-crawl

# 断点续跑某次未完成的发布
uv run python -X utf8 -u tools\ccnu_kb_pipeline.py run --resume data\ccnu_kb\releases\kb-20261126-v2-ocr
```

### 4. 状态查看、独立校验与队友离线打分
```powershell
# 查看当前最新发布版本 (LATEST.json) 与后台采集状态
uv run python -X utf8 tools\ccnu_kb_pipeline.py status

# 校验任意交付包的 SHA-256、计数、切块上限与覆盖率
uv run python -X utf8 tools\ccnu_kb_pipeline.py verify --delivery data\ccnu_kb\releases\<run-id>\05_delivery

# 存储/检索队友提交 Top-5 预测结果，一键计算 Recall@5 / 版本时效 / 隔离零泄漏率
uv run python -X utf8 tools\ccnu_kb_pipeline.py eval-score --benchmark <delivery>\eval\golden_benchmark.jsonl --predictions preds.jsonl -k 5
```

---

## 三、最终交付包目录结构（移交存储/检索层队友）

读取 `data/ccnu_kb/LATEST.json` 中的 `delivery_dir` 即可定位最新已通过验收的自包含交付包 `05_delivery/`：

| 文件 | 说明 |
| :--- | :--- |
| `documents.jsonl.gz` | 全量统一文档（网页 + 可读附件同构，含 M2 规范标题、简介、受众、主题词、关键事实与双向关联） |
| `chunks.jsonl.gz` | 上下文语义切块（`embed_text` 自动注入来源/类型/日期/标题/章节/主题词，直接入 ES 与向量库） |
| `kb_catalog/kb_manifest.json` | 知识库总览、四池规模、M2 覆盖与 Agent 推荐工具路由 |
| `kb_catalog/sources_catalog.json` | 全校各官网站点权威分级（T1/T2/T3）与职能画像 |
| `kb_catalog/coverage_gaps.json` | 验证码/403/收录偏少站点盲区清单（供 Agent 诚实拒答） |
| `kb_catalog/topics_catalog.json` | 全校高频 Top 120 主题词与目标受众分布 |
| `eval/golden_benchmark.jsonl` | M3 60 题黄金评测基准集（6 大实战场景） |
| `DATA_LAYER_HANDOFF.md` | 下游存储/检索与 Agent 4 工具对接契约手册 |
| `pipeline_audit_report.md` | 当次发布完整质量审计与费用报告 |
| `checksums.sha256` | 全量交付件 SHA-256 校验清单 |

---

## 四、代码结构与回归测试

- `tools/ccnu_kb_pipeline.py`：全流程统一 CLI 入口
- `tools/ccnu_kb/{pipeline,attachment_rescue,builder,cleaner,classifier,chunker,catalog,enrich_m2,bailian_batch,eval_m3}.py`：核心数据层模块（含按 `sha256` 持久化的附件 OCR/解压补救层）
- `tools/ccnu_web_pilot.py`、`tools/ccnu_pilot/`：官网网页与附件采集模块
- `tools/ccnu_quality_filter.py`、`tools/ccnu_build_kb_m1.py`、`tools/ccnu_enrich_kb_m2.py`、`tools/ccnu_bailian_batch.py`：各单步向后兼容 CLI

运行数据层自动化单元测试：
```powershell
uv run python -X utf8 -m unittest tests/test_ccnu_kb_pipeline.py tests/test_ccnu_kb_rescue.py tests/test_ccnu_kb_m2.py tests/test_ccnu_kb_m1.py tests/test_ccnu_quality_filter.py -v
```
