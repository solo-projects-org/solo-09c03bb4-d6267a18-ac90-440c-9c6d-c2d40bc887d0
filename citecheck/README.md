# citecheck — 教材引文核对服务

接收 **OpenAI Chat Completions 单 choice 的 SSE 流**，按 `index` 增量还原
交错的 `cite` tool_call，把每条引文与本地教材原文逐 Unicode 码点核对，
回报是否一致、首处不符的 0 起码点下标、实际写盘字节数与比较的字符对数。

## 约束与对应实现

| 约束 | 实现 |
| --- | --- |
| 单 choice SSE，每个事件最多 4 KiB | `app/sse_parser.py` 增量按字节解析，事件原始字节累计超限即 `413` |
| 按 `index` 增量解析交错的 cite 调用 | `app/main.py` 用 `dict[index -> CallState]` 维护各自独立的参数解析器与暂存文件 |
| arguments 仅含字符串 `sid`、`quote`，顺序不限 | `app/args_parser.py` 手写增量 JSON 状态机，键序任意、拒绝其他形状 |
| 转义 / 多字节字符可跨事件 | 增量 UTF-8 解码器 + `\uXXXX`/代理对状态机，逐字节喂入不依赖完整 JSON |
| 按段号查本地教材原文 | `app/textbook.py`，段号白名单校验防目录穿越，未知段号只退该条 |
| 单条引文内存暂存 ≤ 8 KiB UTF-8 | `app/quote_sink.py` 无缓冲文件 IO，达阈值即 flush，峰值实测 ≤ 上限 |
| 逐条回报写盘字节数、比较字符对数 | 响应每条含 `bytes_written_to_disk`、`compared_codepoint_pairs` |
| 参数有误 / 段号未知只退该条 | 该条 `status=rejected` 并带 `error`，同批其余条目照常核对 |
| 收到 `tool_calls` 结束原因 **且** `[DONE]` 才确认 | 二者齐备才 `confirmed`；否则整批 `pending`（流截断） |
| 任意字节切分结论相同 | 解析器与端到端均有单测，1/2/3/5/7/64/1024 字节切分结论一致 |
| 一方先结束也算不符 | `app/compare.py` 逐码点配对，任一方先耗尽即在当前下标判不符 |

## 目录结构

```
app/
  config.py       运行配置（4KiB/8KiB 等，环境变量可覆盖）
  sse_parser.py   增量 SSE 解析（任意字节切分、事件大小核算）
  args_parser.py  增量 JSON arguments 解析（转义/代理对/UTF-8 跨片段）
  quote_sink.py   受控内存缓冲 + 精确落盘字节统计
  textbook.py     段号检索与安全校验
  compare.py      流式逐 Unicode 码点比对
  main.py         FastAPI 路由与批次状态机
data/textbook/    教材原文，文件名即段号（S1.txt、S2.txt）
samples/          可调用样例（流生成器 + 客户端）
tests/            pytest 自测（19 项）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000
```

教材目录以只读卷挂载到容器 `/data/textbook`；引文暂存写到命名卷
`quote-data`（容器内 `/data/quotes`）。可通过环境变量调整上限：

- `CITECHECK_MAX_EVENT_BYTES`（默认 4096）
- `CITECHECK_MAX_QUOTE_BUFFER_BYTES`（默认 8192）
- `CITECHECK_TEXTBOOK_DIR` / `CITECHECK_QUOTE_DIR`

## 接口

- `GET /health` 健康检查
- `GET /segments` 列出已知段号
- `POST /verify`，请求体为原始 SSE（`Content-Type: text/event-stream`）

### 响应语义

- 整批确认：`status="confirmed"`，`items[]` 每条 `verified` 或 `rejected`
- 流截断：`status="pending"`，`reason` 说明缺 `[DONE]` 或结束原因不符，
  该批不出任何比对结论
- 单事件超 4 KiB：HTTP `413`，`status="stream_error"`
- 事件载荷不是合法 JSON：HTTP `400`

每条 `verified` 结果：

```json
{
  "index": 0,
  "status": "verified",
  "sid": "S1",
  "quote_path": "/data/quotes/quote-xxxx.txt",
  "bytes_written_to_disk": 109,
  "compared_codepoint_pairs": 37,
  "match": true,
  "first_mismatch_index": null
}
```

不符时 `match=false`，`first_mismatch_index` 为首个不一致码点的 0 起下标
（一方先结束时等于较短一方的长度），`compared_codepoint_pairs` 为实际配对数。

## 可调用样例

先生成样例 SSE，再用客户端以 **1 字节/块** 的极端切分发给服务：

```bash
# 1) 两条 cite 调用按 index 交错（键序不同，均完整匹配）
python3 samples/client.py interleave

# 2) 超过 8 KiB 的引文先于 sid 到达（多事件承载，边收边落盘）
python3 samples/client.py big-first

# 3) 转义序列被切在两个事件之间（\n 与 \"）
python3 samples/client.py escape-split

# 4) 流截断：无 finish_reason、无 [DONE]，整批待核
python3 samples/client.py truncate

# 任意切分尺寸；--url 可指向其他部署
python3 samples/client.py interleave --chunk 64
```

也可以只看原始 SSE 字节，配合 curl：

```bash
python3 samples/make_stream.py interleave | \
  curl -sS -X POST http://localhost:8000/verify \
    -H "content-type: text/event-stream" --data-binary @-
```

## 本地无 Docker 时运行（开发自测）

依赖可安装到独立目录，不污染系统 Python：

```bash
# 运行时依赖（Docker 镜像内同样使用 requirements.txt）
python3 -m pip install --target=./.deps -r requirements.txt
# 本地跑测试再装开发依赖
python3 -m pip install --target=./.deps -r requirements-dev.txt

PYTHONPATH=./.deps:. \
  CITECHECK_TEXTBOOK_DIR=./data/textbook \
  CITECHECK_QUOTE_DIR=/tmp/citecheck-quotes \
  python3 -m uvicorn app.main:app --port 8000

PYTHONPATH=./.deps:. python3 -m pytest tests/ -q
```
