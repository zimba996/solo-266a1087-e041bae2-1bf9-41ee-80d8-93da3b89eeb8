# 冷库温度采样服务

冷库旧温控器的特点：收到一条 UDP 查询只回一条温度数据，**回包里没有请求编号**。
因此响应只能按「本地端口 + 设备地址」二元组匹配到请求，本服务的端口池正是围绕这个约束实现的。

## 组成

| 服务 | 说明 |
| --- | --- |
| `api` | FastAPI 采样服务，从固定 UDP 端口池发查询 |
| `thermostat-1` / `thermostat-2` | 模拟的旧温控器，应答延迟可调 |
| `api-state` | Compose 命名数据卷，保存崩溃恢复所需的查询日志与隔离截止时间 |

API 在发每个查询前把恢复所需的状态写入数据卷（见「崩溃恢复」）。

## 启动

```bash
docker compose up --build
```

API 监听 `http://127.0.0.1:8000`（交互文档在 `/docs`）。

## API

| 接口 | 说明 |
| --- | --- |
| `GET /sample?device=thermostat-1` | 采样。`200` 返回温度；`404` 未知设备；`409` 该设备无可用端口（忙，立即返回）；`503` 恢复状态无法落盘（查询未发出）；`504` 查询超时 |
| `GET /devices` | 设备列表 |
| `GET /pool` | 端口池状态（在途查询、隔离中的 (端口, 设备) 及来源、匹配/丢弃计数、恢复日志状态），调试用 |
| `GET /healthz` | 健康检查 |

成功响应示例：

```json
{"device": "thermostat-1", "temperature": -18.13, "unit": "celsius", "port": 5002, "latency_ms": 201.3}
```

## 端口池语义

1. **一个端口可同时查不同设备**——回包按源地址区分。
2. **同一设备的在途查询必须用不同端口**——同一端口上同一设备的两条回包无法区分。
3. **查询超时后进入隔离期**：在可配置的隔离期内，丢弃该设备发往原端口的迟到回包，并暂停用该端口查它；**其他设备照常使用这个端口**。
4. 该设备没有任何可用端口时**立即返回 409（忙）**，不排队。

> 注意：隔离期应配置得比温控器最大应答延迟更长，否则迟到的回包可能在隔离期结束后到达，被误认为新查询的响应（无请求编号协议的固有限制）。

## 崩溃恢复

API 意外退出（崩溃、`docker compose kill`、容器被重建）时，旧查询的回包还可能在网络上。重启后固定端口池会被重新监听，若不处理，这些旧回包可能被当成新查询的应答。服务用 Compose 数据卷 `api-state`（容器内 `STATE_DIR=/var/lib/coldstore`）保存恢复所需状态：

1. **发查询前落盘**：每次发 UDP 查询前，先把 `(端口, 设备地址, 设备名, 逾期隔离时长)` 追加到 `query-journal.jsonl` 并 `fsync`。落盘失败时 `/sample` 返回 `503`，且**这次查询不发包**。写盘在 worker 线程中进行，已在等待回包的查询不受影响，仍按原超时设置收包。
2. **恢复未确认的查询**：查询完成时写入 `done`。重启时对只有 `start`、没有 `done`/`quarantine` 的 `(端口, 设备)`，从**恢复时起**隔离，时长沿用该查询落盘时记录的隔离配置（缺省用当前 `QUARANTINE_SECONDS`）。隔离按落盘的设备地址与源端口精确生效——旧回包正是从那个地址发往那个端口。
3. **沿用已有隔离**：已写入绝对截止时间（wall clock）的隔离，重启后沿用原截止时间；**停机时间也计入**隔离期。已过期的隔离直接丢弃。
4. **隔离期间**：丢弃该设备发往原端口的回包，该端口暂停查该设备；其他设备照常使用端口池。恢复出的隔离在 `/pool` 的 `quarantined[].source` 中显示为 `recovery`（原有超时隔离为 `timeout`），`recovered_at_startup` 列出本次恢复的隔离。
5. 启动时若日志无法读取（如数据卷不可写），服务仍启动，但 `/pool` 的 `state.available` 为 `false`，此后所有 `/sample` 均返回 `503` 且不发包——无法确认上次进程留下了什么在途查询时，宁可不发。运行中写盘失败同样会 fail closed（`state.error` 给出原因），直到修复并重启。

日志只追加，重启时重放后压缩为仍有效的隔离记录。数据卷被删除（`docker compose down -v`）等同于全新部署。

## 配置（api 服务环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DEVICES` | 两个本地模拟器 | JSON：`{"名字": "主机:端口"}` |
| `PORT_POOL` | `5001-5005` | 端口池，支持 `5001-5005` 或 `5001,5003` 写法 |
| `QUERY_TIMEOUT_SECONDS` | `2.0` | 查询超时 |
| `QUARANTINE_SECONDS` | `30.0` | 超时后/恢复时的隔离期 |
| `STATE_DIR` | `/var/lib/coldstore` | 恢复日志目录（compose 中挂载 `api-state` 卷） |

compose 中演示值为超时 `1.0s`、隔离 `8.0s`。

## 模拟温控器

环境变量：`LISTEN_PORT`、`RESPONSE_DELAY_SECONDS`（应答延迟）、`RESPONSE_JITTER_SECONDS`（抖动）、`TEMP_BASE`、`TEMP_VAR`。

运行时可向温控器 UDP 端口发控制命令调整延迟（compose 已把 9101/9102 映射到宿主机）：

```bash
# 把 thermostat-1 的应答延迟改为 5 秒（触发 API 超时与隔离）
python3 -c "import socket; s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.sendto(b'SET_DELAY 5', ('127.0.0.1', 9101)); print(s.recvfrom(64)[0])"
```

控制命令：`SET_DELAY <秒>`、`GET_DELAY`、`PING`。其他任意报文都视为温度查询。

## 手动验证

```bash
curl 'http://127.0.0.1:8000/sample?device=thermostat-1'

# 并发打满同一设备（池 5 个端口：5 个成功，其余 409）
seq 10 | xargs -P10 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  'http://127.0.0.1:8000/sample?device=thermostat-1'

# 把 thermostat-1 延迟调到 5s -> 采样返回 504，随后查看 /pool 中的隔离状态
curl 'http://127.0.0.1:8000/pool'
```

## 冒烟测试

部署运行后执行（纯标准库，无额外依赖）：

```bash
python3 scripts/smoke_test.py

# 额外验证崩溃恢复：让脚本负责重启 api（compose）
RESTART_CMD='docker compose restart api' python3 scripts/smoke_test.py
```

覆盖：基本采样、未知设备 404、同设备并发受池大小限制（超出即 409）、超时转 504 并记录隔离、
隔离期内其他设备正常、同设备换端口可用、迟到回包被丢弃、隔离期结束后恢复。
设置 `RESTART_CMD` 后还会在查询在途时重启 api，验证「未确认查询从恢复时起隔离、其他设备照常、
恢复的隔离到期后端口恢复可用」。

## 说明与限制

- 设备地址在 API 启动时解析一次并固定（回包按源地址匹配）；设备容器重建导致 IP 变化时需重启 api。
- 端口池状态在进程内存中，api 只能单 worker 运行。
- 两个设备名解析到同一 `IP:端口` 时会被视为同一设备（共享在途/隔离状态）。
- 恢复日志按「设备名 + 地址」记录；若重启后设备名解析失败，服务会在启动重试后报错退出，与原有行为一致。
