# scala-dht

基于 BitTorrent 扩展协议的元数据抓取爬虫（DHT + BEP 5 / 9 / 10 / 11 / 51）。

只抓取公开的 torrent 元数据（info dict），不下载文件内容。

## 运行

```bash
sbt "run --seconds 60 --data ./data"
```

常用参数：

- `--port <n>`：DHT UDP 端口，默认 6881，被占用时回退到随机端口
- `--data <dir>`：数据目录，默认 `./data`
- `--seconds <n>`：运行指定秒数后退出，默认 0 表示一直运行
- `--concurrency <n>`：最大并发元数据抓取数，默认 64
- `--bootstrap <host:port,...>`：自定义 bootstrap 节点
- `--routing-table <simple|kademlia>`：路由表实现，默认 `simple`（固定上限扁平表），`kademlia` 使用 160 个 k-bucket 的路由表
- `--allow-private`：允许内网/回环 peer 地址（默认会过滤）
- `--blocklist <file>`：blocklist 文件，每行一个 IP、`a.b.c.` 前缀或 CIDR
- `--per-ip <n>`：单 IP 最大并发抓取数，默认 4
- `--rate <n>`：每秒最大新建抓取连接数，默认 200，`0` 表示不限制
- `--http-port <n>`：HTTP API / 管理后台端口，默认 8080，`0` 表示关闭
- `--http-host <host>`：HTTP 绑定地址，默认 `127.0.0.1`
- `--debug`：打印 DHT 响应摘要

## 前台、管理后台与 HTTP API

HTTP 服务基于 Play Framework（Netty），模板使用 Play Twirl。

- 前台：`http://127.0.0.1:8080/`，仅展示审核状态为 `approved` 的种子及其详情（`/torrent/{infohash}`）
- 管理后台：`http://127.0.0.1:8080/admin`，可搜索种子、查看文件列表、审核（通过/拒绝/待审）和删除

API：

- `GET /api/health`：健康检查
- `GET /api/stats`：抓取器与存储统计
- `GET /api/torrents?q=&limit=&offset=&status=`：搜索种子（按名称或文件路径）
- `GET /api/torrents/{infohash}`：种子详情（含文件列表）
- `POST /api/torrents/{infohash}/status?status=approved|rejected|pending`：更新审核状态
- `DELETE /api/torrents/{infohash}`：下架/删除种子

## 数据存储

SQLite 数据库位于 `data/torrents.db`，表结构：

- `torrents`：infohash、名称、大小、piece length、原始 info dict（BLOB）、来源、审核状态、发现时间
- `files`：种子文件列表（路径与大小）

首次启动时若检测到旧版 `data/index.jsonl` + `data/torrents/` 文件存储，会自动导入 SQLite。

## 模块

- `dht.bencode`：Bencode 编解码（严格限制深度与大小）
- `dht.node`：NodeId、路由表、compact 编解码、KRPC/DHT 节点、BEP 51 采样
- `dht.metadata`：TorrentInfo 解析、BT 握手、BEP 10 扩展握手、BEP 9 ut_metadata 抓取与 SHA1 校验、BEP 11 PEX 收集
- `dht.pipeline`：去重、peer 缓存、有界队列、并发抓取与重试、私有地址过滤、blocklist、单 IP 并发限制、全局限速
- `dht.store`：SQLite 持久化、搜索、审核状态、统计
- `admin`：基于 Play Framework 的 HTTP 服务、JSON API 与管理后台（`src/main/twirl/views/admin.scala.html`）
- `front`：基于 Play Twirl 模板的公开前台页面，仅展示已通过审核的种子（`src/main/twirl/views/front/`）

## 测试

```bash
sbt test
```
