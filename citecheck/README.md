# citecheck — 教材引文核对服务与回归样本裁剪

接收 **OpenAI Chat Completions 单 choice 的 SSE 流**，按 `index` 增量还原
交错的 `cite` tool_call，把每条引文与本地教材原文逐 Unicode 码点核对，
回报是否一致、首处不符的 0 起码点下标、实际写盘字节数与比较的字符对数。

此外提供 **`POST /cut` 样本裁剪接口**：从模型响应录包里按“可共享段号
名单”裁出可直接回送 `/verify` 的精简 SSE 回归样本（只保留参数合法且
sid 在名单内的调用与结束事件，同事件内调用分别取舍，编号按原 index
升序从 0 连续重排）。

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
| `/cut` 按名单裁样本、同事件分别取舍 | `app/cutter.py` 两趟增量解析：决策趟校验合法性+sid，导出趟按原事件过滤、保留 id/arguments 原分片、index 按原序从 0 重编号 |
| `/cut` 每条调用片段内存 ≤ 8 KiB UTF-8 | 片段流式喂状态机、不缓存；请求字节假脱机落盘，实测 85 600 字节引文场景导出与闭环均正常 |
| `/cut` 缺结束条件/无入选即报错不出样本 | 422 + 机器可读 `reason`（`missing_done_marker` 等）与逐条诊断，响应为 JSON 而非 SSE |

## 目录结构

```
app/
  config.py       运行配置（4KiB/8KiB 等，环境变量可覆盖）
  sse_parser.py   增量 SSE 解析（任意字节切分、事件大小核算）
  args_parser.py  增量 JSON arguments 解析（转义/代理对/UTF-8 跨片段）
  quote_sink.py   受控内存缓冲 + 精确落盘字节统计
  textbook.py     段号检索与安全校验
  compare.py      流式逐 Unicode 码点比对
  cutter.py       /cut 裁剪：决策趟增量校验 + 导出趟按原事件重写 SSE
  main.py         FastAPI 路由与批次状态机（/verify、/cut、/extract）
data/textbook/    教材原文，文件名即段号（S1.txt、S2.txt）
samples/          可调用样例（流生成器、/verify 客户端、/cut 客户端）
tests/            pytest 自测（37 项：解析器 8 + /verify 14 + /cut 15）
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

- `GET /` 服务与接口清单
- `GET /health` 健康检查
- `GET /segments` 列出已知段号
- `POST /verify`，请求体为原始 SSE（`Content-Type: text/event-stream`）
- `POST /cut`（兼容别名 `POST /extract`），裁剪可共享回归样本，见下节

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

## 样本裁剪接口 `POST /cut`

联调时从模型响应录包里裁出可共享的回归样本：输入与 `/verify` 相同的
**单 choice cite SSE 原始字节**，外加一份**可共享段号名单**；成功时返回
`Content-Type: text/event-stream` 的精简 SSE，可原样 POST 回 `/verify`。

### 名单传法（任选其一）

```bash
# 1) query：逗号分隔（最常用，配合原始 SSE 请求体）
curl -X POST 'http://localhost:8000/cut?sids=S1,S2' \
  -H 'content-type: text/event-stream' --data-binary @recording.sse

# 2) query：重复参数
curl -X POST 'http://localhost:8000/cut?sids=S1&sids=S2' ...

# 3) 请求头
curl -X POST http://localhost:8000/cut -H 'X-Share-Sids: S1,S2' ...

# 4) JSON 信封（SSE 作为字符串字段）
curl -X POST http://localhost:8000/cut -H 'content-type: application/json' \
  -d '{"sids": ["S1", "S2"], "sse": "<原始 SSE 文本>"}'
```

段号只允许 `[A-Za-z0-9_-]+`；名单缺失/为空/含非法段号返回 HTTP `400`
`{"status":"cut_failed","reason":"invalid_share_sids|empty_share_sids|..."}`。

### 裁剪规则（与需求逐条对应）

- **入选条件**：该原 `index` 的完整 arguments 通过与 `/verify` 相同的
  增量 JSON 校验（平铺对象、仅字符串键 `sid`/`quote`、键不重复、转义与
  UTF-8/代理对合法），且解析出的 `sid` 在名单内。参数非法或 sid 不在
  名单的调用一律剔除——**同一事件 `tool_calls` 数组里的各条分别取舍**。
- **保留原貌**：入选条目的 `id`、`type`、`function.name` 以及每个
  `arguments` **原分片字符串**（含跨事件分片）原样保留；输出事件与输入
  事件一一对应，**沿用原事件分组与先后顺序**；不含入选调用的事件整体
  丢弃，role 等无关事件丢弃。
- **重新编号**：输出 `index` 按**原 index 升序**从 `0` 连续编号
  （如原 `3,5,9` 入选 -> 新 `0,1,2`），响应头
  `X-Cut-Selected-Calls`、`X-Cut-New-Indices` 回报映射。
- **结束事件**：保留 `finish_reason="tool_calls"` 的结束 data 事件与
  `data: [DONE]`，保证导出样本回送 `/verify` 能得到 `confirmed`。
- **失败不产出样本**：缺 `[DONE]` -> `422 missing_done_marker`；
  缺 tool_calls 结束原因 -> `422 missing_tool_calls_finish_reason`；
  结束原因不是 tool_calls -> `422 unexpected_finish_reason`；
  没有任何调用入选 -> `422 no_selected_calls`（`details.calls` 逐条给出
  `invalid_arguments` / `sid_not_in_share_list` 等原因）。响应体是 JSON
  原因而非 SSE。单事件超 4 KiB 仍为 `413`，事件载荷非 JSON 为 `400`。
- **内存边界**：决策趟用 `IncrementalArgumentsParser` 流式消费片段
  （引文码点送空 sink 丢弃），**不缓存任何调用的 arguments 片段**；
  请求原始字节同时假脱机到临时文件（超过 64 KiB 自动落盘），导出趟
  再按事件重读重写。每条调用跨事件在内存中暂存的 arguments 片段合计为
  0 字节，满足“合计最多 8 KiB（UTF-8）”的约定；`CallCutState.
  arguments_utf8_bytes` 仅累计字节计数用于诊断。因此超过 8 KiB 的引文
  先于 sid 到达也能正常裁剪（见 `big-first` 样例，实测 85 600 字节引文）。
- **切分确定性**：SSE/arguments 解析器均为增量状态机，任意 HTTP 请求
  字节切分（1/2/3/5/7/31/64/1024/整块）下，`/cut` 导出的 SSE 逐字节
  相同（`tests/test_cut.py::test_cut_export_identical_under_arbitrary_splits`）。

### 可调用的裁剪样例客户端

```bash
# 同事件有留有删（原 index 3 留 / 5 因 S2 不在名单删 / 7 参数非法删，
# 原 index 9 跨两事件保留），默认 1 字节/块极端切分，并自动回送 /verify
python3 samples/cut_client.py mixed --sids S1 --roundtrip

# 名单含 S1,S2：原 3/5/9 三条全部入选，重编号 0/1/2
python3 samples/cut_client.py mixed --sids S1,S2 --chunk 3 --roundtrip

# 超过 8 KiB 的引文先于 sid（S2）到达，64 字节切分，闭环核对
python3 samples/cut_client.py big-first --sids S2 --chunk 64 --roundtrip

# 流截断录制：服务返回 422 missing_done_marker，不出样本
python3 samples/cut_client.py truncate --sids S1
```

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

# 裁剪专项样例（同一事件有留有删）直接管道给 /cut，再把导出存盘回送 /verify
python3 samples/make_stream.py cut-mixed | \
  curl -sS -X POST 'http://localhost:8000/cut?sids=S1' \
    -H "content-type: text/event-stream" --data-binary @- \
  > /tmp/regression-sample.sse
curl -sS -X POST http://localhost:8000/verify \
  -H "content-type: text/event-stream" --data-binary @/tmp/regression-sample.sse
```

`samples/cut_client.py` 与 `samples/client.py` 都依赖 `httpx`（已在
`requirements.txt` 中，Docker 镜像内已装；宿主机按下面的 `.deps` 方式
安装后用 `PYTHONPATH=./.deps` 运行即可）。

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
