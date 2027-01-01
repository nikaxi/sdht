import admin.ApiServer
import dht.node.{DhtConfig, RoutingTableType}
import dht.pipeline.{Crawler, CrawlerConfig}

import java.nio.file.Paths

@main def app(args: String*): Unit =
  val options = parseArgs(args.toList)
  if options.contains("help") then
    printUsage()
  else
    val port = options.get("port").flatMap(_.toIntOption).getOrElse(6881)
    val dataDir = Paths.get(options.getOrElse("data", "data"))
    val seconds = options.get("seconds").flatMap(_.toLongOption).getOrElse(0L)
    val concurrency = options.get("concurrency").flatMap(_.toIntOption).getOrElse(64)
    val httpPort = options.get("http-port").flatMap(_.toIntOption).getOrElse(8080)
    val httpHost = options.getOrElse("http-host", "127.0.0.1")
    val bootstrap = options.get("bootstrap") match
      case Some(value) => value.split(',').map(_.trim).filter(_.nonEmpty).toList
      case None        => DhtConfig().bootstrapNodes
    val routingTableType = options.get("routing-table") match
      case None => RoutingTableType.Kademlia
      case Some("kademlia")      => RoutingTableType.Kademlia
      case Some("simple") => RoutingTableType.Simple
      case Some(other) =>
        throw new IllegalArgumentException(
          s"unknown routing table '$other' (expected 'simple' or 'kademlia')"
        )

    val config = CrawlerConfig(
      dataDir = dataDir,
      dht = DhtConfig(
        port = port,
        bootstrapNodes = bootstrap,
        routingTableType = routingTableType,
        debug = options.contains("debug")
      ),
      maxConcurrentFetches = concurrency,
      filterPrivatePeers = !options.contains("allow-private"),
      blocklistFile = options.get("blocklist").map(Paths.get(_)),
      maxPeersPerIp = options.get("per-ip").flatMap(_.toIntOption).getOrElse(4),
      maxConnectionsPerSecond = options.get("rate").flatMap(_.toIntOption).getOrElse(200)
    )
    val crawler = new Crawler(config)
    crawler.start()
    val api =
      if httpPort > 0 then
        try
          val server = new ApiServer(httpPort, crawler.store, () => crawler.snapshot, httpHost)
          server.start()
          println(s"[api] front UI: http://$httpHost:${server.localPort}/")
          println(s"[api] admin UI: http://$httpHost:${server.localPort}/admin")
          Some(server)
        catch
          case e: Exception =>
            println(s"[api] failed to start on $httpHost:$httpPort: ${e.getMessage}")
            None
      else None

    Runtime.getRuntime.addShutdownHook(new Thread(() => {
      api.foreach(_.stop())
      crawler.stop()
    }))

    if seconds > 0 then
      try Thread.sleep(seconds * 1000L)
      catch case _: InterruptedException => ()
      api.foreach(_.stop())
      crawler.stop()
      println(s"[crawler] stopped after ${seconds}s, stored=${config.dataDir.toAbsolutePath}")
    else
      println("[crawler] running (press Ctrl+C to stop)")
      Thread.currentThread().join()

private def parseArgs(args: List[String]): Map[String, String] =
  val result = scala.collection.mutable.Map.empty[String, String]
  var rest = args
  while rest.nonEmpty do
    val arg = rest.head
    if arg.startsWith("--") then
      val key = arg.drop(2)
      rest.tail match
        case value :: tail if !value.startsWith("--") =>
          result.put(key, value)
          rest = tail
        case _ =>
          result.put(key, "true")
          rest = rest.tail
    else rest = rest.tail
  result.toMap

private def printUsage(): Unit =
  println(
    """Usage: sbt "run [options]"
      |  --port <n>           UDP port for the DHT node (default 6881, fallback to random)
      |  --data <dir>         data directory (default ./data)
      |  --seconds <n>        stop after n seconds (default 0 = run forever)
      |  --concurrency <n>    max concurrent metadata fetches (default 64)
      |  --bootstrap <list>   comma separated bootstrap nodes host:port
      |  --routing-table <t>  routing table implementation: simple or kademlia (default simple)
      |  --allow-private      allow private/loopback peer addresses (default filters them)
      |  --blocklist <file>   blocklist file: one IP, prefix (a.b.c.) or CIDR per line
      |  --per-ip <n>         max concurrent fetches per peer IP (default 4)
      |  --rate <n>           max new fetches per second, 0 = unlimited (default 200)
      |  --http-port <n>      HTTP API/admin port (default 8080, 0 = disable)
      |  --http-host <host>   HTTP bind host (default 127.0.0.1)
      |  --debug              log DHT response summaries
      |""".stripMargin
  )
