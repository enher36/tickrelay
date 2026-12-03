# TickRelay

TickRelay 是面向 Server B 的加密货币行情网关。Server A 接入 OKX、Binance 和 Bitget，将现货与永续合约行情转换为统一格式，并提供 REST 查询、WebSocket 订阅、交易所原生 HTTP 接口转发和主动推送。

~~~text
OKX / Binance / Bitget
   │ REST / WebSocket
   ▼
Server A ── REST / WebSocket / HTTP 代理 ──► Server B 拉取
   │ 共用行情 WebSocket 订阅
   └────── Webhook / Reverse WS ──────────► Server B 接收
~~~

轮询任务与 REST 请求共用交易所 HTTP 客户端和每交易所限流器。WebSocket 推送任务与下游客户端共用行情订阅，同一主题只保持一条上游连接。

## 目录

| 路径 | 用途 |
| --- | --- |
| `cmd/tickrelay` | 网关入口、配置加载和优雅停机 |
| `internal/exchange` | 交易所适配器和出站传输 |
| `internal/server` | HTTP 路由、行情缓存、健康检查、日志和指标 |
| `internal/proxy`、`internal/hub`、`internal/pusher` | 原生 HTTP 转发、主题共享和主动推送 |
| `internal/config`、`internal/model`、`internal/security` | 配置、统一行情模型和认证 |
| `internal/cache`、`internal/ratelimit`、`internal/metrics` | TTL 缓存、限流与退避、遥测 |
| `pkg/client` | Server B 的 Go SDK |
| `examples` | Go 拉取示例、Go 推送接收端和 Python 参考客户端 |

## 启动

使用 Go 1.22 或更新版本。先将模板复制为本地配置，替换 `security.api_keys` 和 `security.hmac_secret`。启用推送时也要替换对应任务的 `hmac_secret`。

~~~sh
cp configs/config.example.yaml configs/config.yaml
make build
./bin/tickrelay -config configs/config.yaml
curl -fsS http://127.0.0.1:8080/healthz
~~~

Windows PowerShell 可以直接使用 Go 命令。

~~~powershell
Copy-Item configs/config.example.yaml configs/config.yaml
go build -o bin/tickrelay.exe ./cmd/tickrelay
.\bin\tickrelay.exe -config configs/config.yaml
~~~

`TICKRELAY_CONFIG` 可指定配置路径，显式 `-config` 优先。省略路径时使用默认值和环境变量。默认配置没有 API 密钥，此时只有探针可用。收到 SIGINT 或 SIGTERM 后，服务会进入未就绪状态，在统一的停机时限内等待 HTTP 请求、关闭 WebSocket 并排空推送队列。

使用 Docker Compose 时，先准备同一份配置。Compose 将构建并运行 `tickrelay:local` 镜像。

~~~sh
docker compose up -d --build
docker compose logs -f tickrelay
~~~

Compose 将配置只读挂载到 `/app/configs/config.yaml`，默认发布端口 8080，以容器内的 HTTP `/healthz` 检查存活。若修改监听端口或启用 Server A 自身 TLS，要同步调整端口映射、健康检查协议和证书挂载。容器内的 `127.0.0.1` 指向容器本身。推送到宿主机或另一容器时，使用容器可达的主机名，并让接收端监听相应地址。

## 配置

完整模板在 `configs/config.example.yaml`。配置优先级为环境变量、YAML、内置默认值。环境变量以 `TICKRELAY_` 开头，后接 YAML 键路径的大写形式，例如 `TICKRELAY_SERVER_LISTEN_ADDR`。字符串列表可使用逗号分隔，`TICKRELAY_PUSH_JOBS` 接收 YAML 列表。

| 配置段 | 主要字段 |
| --- | --- |
| `server` | `listen_addr`、`read_timeout`、`write_timeout`、`idle_timeout`、`shutdown_timeout`，以及 `tls.enabled/cert_file/key_file`。超时时长可写为 `10s`。 |
| `security` | `api_keys`、`hmac_secret`、`require_hmac`、`timestamp_skew_sec`、`nonce_ttl_sec`、`allowed_ips`、`trusted_proxies`。IP 列表接受单个地址与 CIDR。 |
| `outbound` | `proxy_url` 接受 HTTP(S) 或 SOCKS5，`timeout_sec`、`max_idle_conns`、`max_retries`、`retry_base_backoff_ms` 控制交易所传输。 |
| `exchanges` | 每个交易所设置 `enabled`、`spot_base_url`、`futures_base_url`、`spot_ws_url`、`futures_ws_url`、`rate_limit_rps` 和 `rate_limit_burst`。 |
| `cache` | `enabled`、`max_entries`，及 `ticker_ttl_ms`、`order_book_ttl_ms`、`kline_ttl_ms`、`funding_rate_ttl_ms`。 |
| `proxy` | `enabled`、`allowed_methods`、`allow_private_headers`、`max_body_bytes` 和 `timeout_sec`。 |
| `push` | 全局开关 `enabled` 和任务列表 `jobs`，详见主动推送。 |
| `logging` | `level` 支持 `debug/info/warn/error`，`format` 支持 `json/text`。 |

## Pull REST

除 `/healthz` 和 `/readyz` 外，所有路由都要求有效的 `X-API-Key`。启用 HMAC 时还需要签名头。查询参数中，`exchange` 使用 `okx`、`binance` 或 `bitget`，`market` 使用 `spot` 或 `perp`。推荐传入 `BTC-USDT` 格式的交易对。时间戳及行情查询的时间边界使用 Unix 毫秒，资金费率以小数表示，例如 `0.0002` 对应 0.02%。

| 方法和路径 | 参数与结果 |
| --- | --- |
| `GET /healthz` | 返回 `{"status":"ok","time":…}`。 |
| `GET /readyz` | 注册了适配器且服务仍接收流量时返回 200 和 `status=ready`，否则返回 503 和 `status=not_ready`。 |
| `GET /metrics` | Prometheus 文本，指标名以 `tickrelay_` 开头。传入 `format=json` 获取指标快照，包括 HTTP、上游、缓存、WS、代理和推送统计。 |
| `GET /api/v1/market/ticker` | `exchange`、`symbol` 必填，`market` 默认 `spot`。使用 `exchange=all` 并发查询所有已启用交易所。 |
| `GET /api/v1/market/klines` | `exchange`、`symbol`、`interval` 必填。可选 `market`、`start_time`、`end_time` 和 `limit`。周期示例 `1m`、`1h`、`1d`，支持范围取决于交易所。 |
| `GET /api/v1/market/orderbook` | `exchange`、`symbol` 必填，可选 `market` 和 `depth`。盘口档位字段为 `price`、`size`。 |
| `GET /api/v1/market/funding-rate` | `exchange`、`symbol` 必填，默认 `perp`。传入 `history=true` 或大于 1 的 `limit` 查询历史，返回资金费率数组。 |
| `GET /api/v1/push/status` | 返回推送任务状态数组。 |
| `/api/v1/proxy/{exchange}/{scope}/{path...}` | 按配置允许的方法转发原生 HTTP 请求。 |
| `GET /ws/v1/stream` | 升级为行情 WebSocket。 |

行情与推送状态响应使用 `{code, message, data, meta}`。成功时 `code=0`，`meta` 包含 `cached`、`latency_ms`、`server_time`、`request_id`，行情响应还带有 `exchange`、`market`。客户端可传入 `X-Request-ID`，服务会将其返回到响应头。行情接口支持 `nocache=true`，该次查询绕过缓存读写。

`exchange=all` 的 `data` 包含 `results` 和 `errors` 两个按交易所命名的对象。失败的交易所出现在 `errors` 中，成功结果继续返回。所有已启用交易所都命中缓存时 `meta.cached` 才为 `true`。

## WebSocket 订阅

连接 `ws://<tickrelay-host>/ws/v1/stream` 或对应的 `wss://` 地址。使用认证请求头。无法自定义头的浏览器也可把认证参数放在查询字符串中，详见签名章节。

~~~json
{"op":"subscribe","args":[{"exchange":"binance","market":"spot","channel":"ticker","symbol":"BTC-USDT"}]}
{"op":"subscribe","args":[{"exchange":"okx","market":"perp","channel":"kline","symbol":"BTC-USDT","interval":"1m"}]}
{"op":"unsubscribe","args":[{"exchange":"binance","market":"spot","channel":"ticker","symbol":"BTC-USDT"}]}
{"op":"ping"}
~~~

频道为 `ticker`、`kline`、`orderbook` 和 `funding_rate`。资金费率只用于永续市场。K 线主题要求 `interval`，其他频道忽略该字段。盘口主题接受可选的 `depth`。行情主题按 `exchange:market:channel:symbol:interval` 归并，部分连接断开后会自动重连。每个连接可订阅最多 128 个主题。

服务发送 `ack`、`data`、`error` 和 `pong`。数据与确认消息可包含 `exchange`、`market`、`channel`、`symbol` 和 `data`，错误消息带有 `error`，所有类型包含毫秒 `timestamp`。连接使用 WS 控制帧保活，应用层的 `ping` 也会收到 `{"type":"pong","timestamp":…}`。积压超过客户端缓冲区时会淘汰较旧消息。

## 透明 HTTP 代理

例如 `GET /api/v1/proxy/binance/spot/api/v3/ticker/price?symbol=BTCUSDT`。范围 `spot` 和 `default` 使用交易所配置的现货 REST 基址，`futures` 使用永续 REST 基址。代理拒绝目录穿越和非法路径，保留原始查询参数与上游状态、响应头和响应体。上游重定向直接返回给调用方。

代理剥离逐跳头和 Server A 的 `X-API-Key`、`X-Timestamp`、`X-Nonce`、`X-Signature`。只有开启 `allow_private_headers` 时才转发 `Authorization` 和当前交易所对应的认证头，包括 Binance 的 `X-MBX-APIKEY`、OKX 的 `OK-ACCESS-*`、Bitget 的 `ACCESS-*`。调用私有接口时，需按该交易所的规则另外生成其签名。

## 主动推送

启用 `push.enabled` 和对应的 `jobs[].enabled`。每个任务配置唯一的 `name`、`exchange`、`market`、`channel`、`symbol` 和 `target_url`。K 线任务配置 `interval`，盘口任务可设置 `depth`。任务 `mode=ws` 使用共享 WebSocket，`mode=poll` 使用 `poll_interval_ms` 定时查询。两个模式都产生统一的 `StreamMessage`。每个任务可设置 `headers` 和有界的 `queue_size`。队列满时丢弃新消息并累计 `dropped`。

### Webhook

选择 `sink_type=webhook`。Server A 使用 POST，达到 `batch_size` 或等待到 `flush_interval_ms` 时调用目标。配置 `gzip: true` 启用压缩和 `Content-Encoding: gzip`。配置 `hmac_secret` 则签名实际发送的字节。网络错误、429 和 5xx 可按 `max_retries` 退避重试，每次使用新 nonce。

~~~json
{"job":"btc-ticker-webhook","sent_at":1700000000000,"count":1,"items":[{"type":"data","exchange":"binance","market":"spot","channel":"ticker","symbol":"BTC-USDT","data":{"last":42000},"timestamp":1700000000000}]}
~~~

Server B 确认接收后返回 2xx。业务侧若需要防止重试造成重复处理，应使用自己的业务幂等键。

### Reverse WS

选择 `sink_type=reverse_ws`，让 Server A 主动连接 Server B 的 `ws://` 或 `wss://` 地址。每个文本帧是一个 `StreamMessage`，连接带有 WS 控制帧保活和自动退避重连。设置 `hmac_secret` 时，Server A 会对空请求体的 GET 握手签名。

`GET /api/v1/push/status` 返回每个任务的 `name`、`enabled`、`mode`、`sink_type`、`running`、`queue_depth`、`sent`、`failed`、`retried`、`dropped`、`last_sent_at`、`last_error`。发送计数按消息累计，重试计数按尝试累计，反向 WS 连接故障也记录失败。WebSocket 无应用层投递确认。

## HMAC-SHA256 签名

`X-Timestamp` 使用十进制 Unix **秒**，`X-Nonce` 每次随机生成，例如取 16 个随机字节转为十六进制。签名输入为下面六行，以单个 LF 分隔，末尾无换行。空查询占一行。

~~~text
METHOD
ESCAPED_PATH
RAW_QUERY
TIMESTAMP
NONCE
SHA256_HEX(BODY)
~~~

`METHOD` 为大写方法，`ESCAPED_PATH` 包含开头的 `/` 并保留路径百分号编码，`RAW_QUERY` 不含问号且保留参数顺序和转义大小写。以共享密钥对整个输入执行 HMAC-SHA256，将十六进制结果放在 `X-Signature`。无请求体时，计算零字节的 SHA-256。Webhook 的 `BODY` 是 HTTP 线上实体字节，启用 gzip 时先验证压缩字节再解压。反向 WS 握手采用相同格式。

浏览器可提供 `?api_key=…&ts=…&nonce=…&sig=…`。此时构造 `RAW_QUERY` 时移除 `sig` 参数，其余部分维持原始编码和顺序。常规 SDK 使用请求头。每次 HTTP 请求、初次连接和重新连接都应生成新时间戳与 nonce。

## Server B 示例

Go SDK 的包路径为 `github.com/enher36/tickrelay/pkg/client`。在外部 Go 项目中运行以下命令安装客户端。

~~~sh
go get github.com/enher36/tickrelay/pkg/client
~~~

在项目中构造客户端并传入可取消的上下文。

~~~go
c, err := client.New(client.Options{
    BaseURL: "https://gateway.example.com",
    APIKey: apiKey, HMACSecret: secret, UseHMAC: true,
})
if err != nil {
    return err
}
ticker, err := c.GetTicker(ctx, client.MarketQuery{Exchange: "binance", Symbol: "BTC-USDT"})
if err != nil {
    return err
}
fmt.Println(ticker.Data.Last, ticker.Meta.Cached)
~~~

运行完整拉取示例，覆盖行情 REST、聚合、原生代理和实时 WS。

~~~sh
export TICKRELAY_BASE_URL=http://127.0.0.1:8080
export TICKRELAY_API_KEY='<Server A API key>'
export TICKRELAY_HMAC_SECRET='<Server A HMAC secret>'
go run ./examples/b-server-pull
~~~

在 Server B 上分别配置 Webhook 和 Reverse WS 的接收密钥。示例监听 9090，`B_LISTEN_ADDR` 可覆盖默认监听地址。Webhook 使用 `client.WebhookMiddleware` 验签、检测 nonce 重放、解压缩，并把 JSON 请求体交给业务处理器。独立验签可调用 `client.VerifyWebhookRequest`。

~~~sh
export B_WEBHOOK_HMAC_SECRET='<Webhook job secret>'
export B_REVERSE_WS_HMAC_SECRET='<Reverse WS job secret>'
go run ./examples/b-server-webhook
~~~

Python 3 客户端只使用标准库，复用相同的 `TICKRELAY_BASE_URL`、`TICKRELAY_API_KEY` 和 `TICKRELAY_HMAC_SECRET`。可用 `Client.request` 调用其他 REST 接口，也可用 `verify_webhook` 验签和解压。Python 接收端须为已验签的 nonce 自行维护重放缓存。

~~~sh
python3 examples/b-server-python/client.py --exchange all --symbol BTC-USDT
~~~

## 生产安全

- 使用 HTTPS/WSS，启用 API 密钥与 HMAC，保持两端系统时钟同步。为每项推送任务使用独立密钥并定期轮换。
- 配置 `allowed_ips` 限制 Server B 来源。只有可信反向代理应出现在 `trusted_proxies`，并由该代理正确维护 `X-Forwarded-For`。避免在日志中记录携带凭据的查询字符串或认证头。
- 将上游基址、出站代理和推送目标作为受控配置管理。原生代理可关闭，启用时按需求开放方法和私有头。
- 对接收端设置合适的请求体、解压后负载与 WebSocket 帧大小限额。多实例部署时，在接收端跨实例共享 nonce 或业务幂等状态。网关的请求 nonce、缓存与指标均在单进程内维护。

本地检查可运行 `make vet`、`make test` 和 `make test-race`。使用 `make build-linux` 生成 Linux amd64 静态二进制，或用 `make docker-build` 构建镜像。
