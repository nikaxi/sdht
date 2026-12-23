package dht.http

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import dht.pipeline.CrawlerStats
import dht.store.{MetadataStore, TorrentDetail, TorrentStatus, TorrentSummary}

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

final class ApiServer(
    port: Int,
    store: MetadataStore,
    statsProvider: () => CrawlerStats,
    host: String = "127.0.0.1"
):
  private var server: HttpServer = null
  private var executor: ExecutorService = null
  @volatile private var boundPort: Int = -1

  def localPort: Int = boundPort

  def start(): Unit =
    server = HttpServer.create(new InetSocketAddress(host, port), 0)
    executor = Executors.newFixedThreadPool(
      4,
      r => {
        val t = new Thread(r, "api-server")
        t.setDaemon(true)
        t
      }
    )
    server.createContext("/", exchange => handle(exchange))
    server.setExecutor(executor)
    server.start()
    boundPort = server.getAddress.getPort

  def stop(): Unit =
    if server != null then
      try server.stop(0) catch case _: Exception => ()
    if executor != null then executor.shutdownNow()

  private def handle(exchange: HttpExchange): Unit =
    val method = exchange.getRequestMethod.toUpperCase
    val path = exchange.getRequestURI.getPath
    try
      exchange.getResponseHeaders.set("Access-Control-Allow-Origin", "*")
      if method == "OPTIONS" then
        exchange.getResponseHeaders.set("Access-Control-Allow-Methods", "GET,POST,DELETE,OPTIONS")
        exchange.getResponseHeaders.set("Access-Control-Allow-Headers", "Content-Type")
        exchange.sendResponseHeaders(204, -1)
      else if path == "/" && method == "GET" then
        sendText(exchange, 200, "text/html; charset=utf-8", AdminPageHtml)
      else if path == "/api/health" && method == "GET" then
        sendJson(exchange, 200, Json.obj("status" -> Json.str("ok")))
      else if path == "/api/stats" && method == "GET" then
        handleStats(exchange)
      else if path == "/api/torrents" && method == "GET" then
        handleList(exchange)
      else if path.startsWith("/api/torrents/") then
        handleTorrentSubpath(exchange, method, path)
      else
        sendJson(exchange, 404, Json.obj("error" -> Json.str("not found")))
    catch
      case e: Exception =>
        try sendJson(exchange, 500, Json.obj("error" -> Json.str(e.getClass.getSimpleName + ": " + e.getMessage)))
        catch case _: Exception => ()
    finally
      try exchange.close() catch case _: Exception => ()

  private def handleStats(exchange: HttpExchange): Unit =
    val cs = statsProvider()
    val ss = store.stats
    val crawlerJson = Json.obj(
      "running" -> Json.bool(cs.running),
      "discovered" -> Json.num(cs.discovered),
      "peers" -> Json.num(cs.peers),
      "fetched" -> Json.num(cs.fetched),
      "failed" -> Json.num(cs.failed),
      "skippedPrivate" -> Json.num(cs.skippedPrivate),
      "pending" -> Json.num(cs.pending),
      "queue" -> Json.num(cs.queue),
      "dhtNodes" -> Json.num(cs.dhtNodes),
      "udpPort" -> Json.num(cs.udpPort)
    )
    val storeJson = Json.obj(
      "total" -> Json.num(ss.total),
      "pending" -> Json.num(ss.pending),
      "approved" -> Json.num(ss.approved),
      "rejected" -> Json.num(ss.rejected),
      "totalSize" -> Json.num(ss.totalSize),
      "known" -> Json.num(cs.known)
    )
    sendJson(exchange, 200, Json.obj("crawler" -> crawlerJson, "store" -> storeJson))

  private def handleList(exchange: HttpExchange): Unit =
    val params = queryParams(exchange)
    val q = params.getOrElse("q", "")
    val limit = params.get("limit").flatMap(_.toIntOption).getOrElse(50)
    val offset = params.get("offset").flatMap(_.toIntOption).getOrElse(0)
    val status = params.get("status").filter(_.nonEmpty)
    val (rows, total) = store.search(q, limit, offset, status)
    val body = Json.obj(
      "total" -> Json.num(total),
      "limit" -> Json.num(limit.max(1).min(200)),
      "offset" -> Json.num(offset.max(0)),
      "items" -> Json.arr(rows.map(s => Json.obj(summaryFields(s)*)))
    )
    sendJson(exchange, 200, body)

  private def handleTorrentSubpath(exchange: HttpExchange, method: String, path: String): Unit =
    val rest = path.stripPrefix("/api/torrents/")
    val parts = rest.split("/").filter(_.nonEmpty)
    parts match
      case Array(hex) if method == "GET" =>
        store.get(hex) match
          case Some(detail) => sendJson(exchange, 200, detailJson(detail))
          case None         => sendJson(exchange, 404, Json.obj("error" -> Json.str("torrent not found")))
      case Array(hex) if method == "DELETE" =>
        if store.delete(hex) then sendJson(exchange, 200, Json.obj("deleted" -> Json.bool(true)))
        else sendJson(exchange, 404, Json.obj("error" -> Json.str("torrent not found")))
      case Array(hex, action) if method == "POST" && (action == "status" || action == "review") =>
        val body = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
        val status = queryParams(exchange)
          .get("status")
          .orElse(extractStatus(body))
          .map(_.trim.toLowerCase)
          .getOrElse("")
        if !TorrentStatus.All.contains(status) then
          sendJson(exchange, 400, Json.obj("error" -> Json.str("invalid status, expected pending/approved/rejected")))
        else if store.updateStatus(hex, status) then
          sendJson(exchange, 200, Json.obj("updated" -> Json.bool(true), "status" -> Json.str(status)))
        else
          sendJson(exchange, 404, Json.obj("error" -> Json.str("torrent not found")))
      case _ =>
        sendJson(exchange, 404, Json.obj("error" -> Json.str("not found")))

  private def summaryFields(s: TorrentSummary): Seq[(String, String)] =
    Seq(
      "infohash" -> Json.str(s.infohash),
      "name" -> Json.str(s.name),
      "totalSize" -> Json.num(s.totalSize),
      "pieceLength" -> Json.num(s.pieceLength),
      "fileCount" -> Json.num(s.fileCount),
      "isPrivate" -> Json.bool(s.isPrivate),
      "rawSize" -> Json.num(s.rawSize),
      "source" -> Json.str(s.source),
      "status" -> Json.str(s.status),
      "firstSeen" -> Json.num(s.firstSeen),
      "lastSeen" -> Json.num(s.lastSeen)
    )

  private def detailJson(d: TorrentDetail): String =
    val filesJson = Json.arr(
      d.files.map(f => Json.obj("path" -> Json.str(f.path), "length" -> Json.num(f.length)))
    )
    Json.obj((summaryFields(d.summary) :+ ("files" -> filesJson))*)

  private def extractStatus(body: String): Option[String] =
    val trimmed = body.trim
    if trimmed.startsWith("{") then
      val regex = """"status"\s*:\s*"([^"]+)"""".r
      regex.findFirstMatchIn(trimmed).map(_.group(1))
    else if trimmed.contains("=") then
      trimmed.split('&').toList
        .map(_.split("=", 2))
        .collectFirst { case Array("status", v) if v.nonEmpty => URLDecoder.decode(v, StandardCharsets.UTF_8) }
    else if trimmed.nonEmpty then Some(trimmed)
    else None

  private def queryParams(exchange: HttpExchange): Map[String, String] =
    val raw = exchange.getRequestURI.getRawQuery
    if raw == null || raw.isEmpty then Map.empty
    else
      raw.split('&').toList.flatMap { pair =>
        pair.split("=", 2) match
          case Array(k, v) =>
            Some(
              URLDecoder.decode(k, StandardCharsets.UTF_8) ->
                URLDecoder.decode(v, StandardCharsets.UTF_8)
            )
          case Array(k) => Some(URLDecoder.decode(k, StandardCharsets.UTF_8) -> "")
          case _        => None
      }.toMap

  private def sendJson(exchange: HttpExchange, status: Int, body: String): Unit =
    sendBytes(exchange, status, "application/json; charset=utf-8", body.getBytes(StandardCharsets.UTF_8))

  private def sendText(exchange: HttpExchange, status: Int, contentType: String, body: String): Unit =
    sendBytes(exchange, status, contentType, body.getBytes(StandardCharsets.UTF_8))

  private def sendBytes(exchange: HttpExchange, status: Int, contentType: String, bytes: Array[Byte]): Unit =
    exchange.getResponseHeaders.set("Content-Type", contentType)
    exchange.sendResponseHeaders(status, bytes.length)
    val out = exchange.getResponseBody
    try out.write(bytes)
    finally out.close()

  private val AdminPageHtml: String =
    """<!doctype html>
      |<html lang="zh-CN">
      |<head>
      |<meta charset="utf-8">
      |<title>scala-dht 管理后台</title>
      |<style>
      |body{font-family:system-ui,sans-serif;margin:24px;background:#f5f7fa;color:#222}
      |input,select,button{padding:6px 10px;margin-right:8px;margin-bottom:6px}
      |table{border-collapse:collapse;width:100%;background:#fff;margin-top:16px}
      |th,td{border:1px solid #ddd;padding:6px 8px;font-size:13px;text-align:left;vertical-align:top}
      |th{background:#eef1f5}
      |.name{max-width:420px;word-break:break-all}
      |.actions button{margin:2px}
      |pre{white-space:pre-wrap;word-break:break-all;background:#fff;padding:12px;border:1px solid #ddd}
      |</style>
      |</head>
      |<body>
      |<h1>scala-dht 管理后台</h1>
      |<div id="stats">加载中...</div>
      |<div>
      |  <input id="q" placeholder="搜索名称或文件路径">
      |  <select id="status">
      |    <option value="">全部状态</option>
      |    <option value="pending">待审核</option>
      |    <option value="approved">已通过</option>
      |    <option value="rejected">已拒绝</option>
      |  </select>
      |  <button onclick="load()">搜索</button>
      |</div>
      |<table>
      |<thead><tr><th>infohash</th><th>名称</th><th>大小</th><th>文件数</th><th>状态</th><th>发现时间</th><th>操作</th></tr></thead>
      |<tbody id="rows"></tbody>
      |</table>
      |<pre id="detail" style="display:none"></pre>
      |<script>
      |function fmtSize(n){
      |  if(n>=1073741824) return (n/1073741824).toFixed(2)+' GB';
      |  if(n>=1048576) return (n/1048576).toFixed(2)+' MB';
      |  if(n>=1024) return (n/1024).toFixed(2)+' KB';
      |  return n+' B';
      |}
      |function td(text, cls){
      |  const el=document.createElement('td');
      |  if(cls) el.className=cls;
      |  el.textContent=text;
      |  return el;
      |}
      |async function load(){
      |  const q=document.getElementById('q').value;
      |  const status=document.getElementById('status').value;
      |  const url='/api/torrents?limit=100&q='+encodeURIComponent(q)+'&status='+encodeURIComponent(status);
      |  const res=await fetch(url);
      |  const data=await res.json();
      |  const tbody=document.getElementById('rows');
      |  tbody.innerHTML='';
      |  for(const t of data.items){
      |    const tr=document.createElement('tr');
      |    tr.appendChild(td(t.infohash));
      |    tr.appendChild(td(t.name,'name'));
      |    tr.appendChild(td(fmtSize(t.totalSize)));
      |    tr.appendChild(td(String(t.fileCount)));
      |    tr.appendChild(td(t.status));
      |    tr.appendChild(td(new Date(t.firstSeen).toLocaleString()));
      |    const actions=document.createElement('td');
      |    actions.className='actions';
      |    const detail=document.createElement('button');
      |    detail.textContent='详情';
      |    detail.onclick=async()=>{
      |      const r=await fetch('/api/torrents/'+t.infohash);
      |      const d=await r.json();
      |      const pre=document.getElementById('detail');
      |      pre.style.display='block';
      |      pre.textContent=d.name+'\n'+d.files.map(f=>f.length+'  '+f.path).join('\n');
      |    };
      |    actions.appendChild(detail);
      |    for(const pair of [['approved','通过'],['rejected','拒绝'],['pending','待审']]){
      |      const b=document.createElement('button');
      |      b.textContent=pair[1];
      |      b.onclick=async()=>{
      |        await fetch('/api/torrents/'+t.infohash+'/status?status='+pair[0],{method:'POST'});
      |        load();
      |      };
      |      actions.appendChild(b);
      |    }
      |    const del=document.createElement('button');
      |    del.textContent='删除';
      |    del.onclick=async()=>{
      |      if(confirm('确定删除 '+t.infohash+' ?')){
      |        await fetch('/api/torrents/'+t.infohash,{method:'DELETE'});
      |        load();
      |      }
      |    };
      |    actions.appendChild(del);
      |    tr.appendChild(actions);
      |    tbody.appendChild(tr);
      |  }
      |  const s=await (await fetch('/api/stats')).json();
      |  document.getElementById('stats').textContent=
      |    '库内 '+s.store.total+' 条（待审 '+s.store.pending+' / 通过 '+s.store.approved+' / 拒绝 '+s.store.rejected+'）'+
      |    ' | 本次发现 '+s.crawler.discovered+'，抓取成功 '+s.crawler.fetched+'，DHT 节点 '+s.crawler.dhtNodes;
      |}
      |load();
      |</script>
      |</body>
      |</html>
      |""".stripMargin
