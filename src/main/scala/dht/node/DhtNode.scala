package dht.node

import dht.bencode.*

import java.net.{BindException, DatagramPacket, DatagramSocket, InetAddress, InetSocketAddress, SocketException}
import java.nio.charset.StandardCharsets
import java.util.Arrays
import java.util.concurrent.{ConcurrentHashMap, Executors, ScheduledExecutorService, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*

final case class DhtConfig(
    port: Int = 6881,
    bootstrapNodes: List[String] = List(
      "router.bittorrent.com:6881",
      "dht.transmissionbt.com:6881",
      "router.utorrent.com:6881"
    ),
    refreshIntervalMs: Long = 5000,
    sampleIntervalMs: Long = 10000,
    queryTimeoutMs: Long = 5000,
    maxPendingQueries: Int = 1024,
    enableBep51: Boolean = true,
    routingTableType: RoutingTableType = RoutingTableType.Simple,
    kademliaBucketSize: Int = 20,
    debug: Boolean = false
)

trait DhtListener:
  def onInfohash(infohash: Array[Byte], peer: Option[PeerAddr]): Unit = ()
  def onPeers(infohash: Array[Byte], peers: List[PeerAddr]): Unit = ()

final class DhtNode(val config: DhtConfig, listener: DhtListener):
  val selfId: NodeId = NodeId.random()
  val routingTable: RoutingTable = config.routingTableType match
    case RoutingTableType.Simple   => new SimpleRoutingTable()
    case RoutingTableType.Kademlia => new KademliaRoutingTable(selfId, config.kademliaBucketSize)

  private final case class Pending(onResponse: BDict => Unit, deadline: Long)

  private val pending = new ConcurrentHashMap[String, Pending]()
  private val tidCounter = new AtomicLong(0)
  private val tokenSecret =
    val b = new Array[Byte](8)
    java.util.concurrent.ThreadLocalRandom.current().nextBytes(b)
    b
  private val scheduler: ScheduledExecutorService = Executors.newScheduledThreadPool(2, r => {
    val t = new Thread(r, "dht-scheduler")
    t.setDaemon(true)
    t
  })

  @volatile private var running = false
  @volatile private var socket: DatagramSocket = null
  private var receiverThread: Thread = null
  private var bootstrapAddrs: List[InetSocketAddress] = Nil

  def localPort: Int = if socket != null then socket.getLocalPort else config.port

  def start(): Unit =
    synchronized {
      if running then return
      socket = bindSocket(config.port)
      running = true
      bootstrapAddrs = config.bootstrapNodes.flatMap(resolveHostPort)
      receiverThread = new Thread(() => receiveLoop(), "dht-receiver")
      receiverThread.setDaemon(true)
      receiverThread.start()
      bootstrap()
      scheduler.scheduleAtFixedRate(() => safe { refreshRouting() }, 2000, config.refreshIntervalMs, TimeUnit.MILLISECONDS)
      scheduler.scheduleAtFixedRate(() => safe { cleanupPending() }, 1000, 1000, TimeUnit.MILLISECONDS)
      if config.enableBep51 then
        scheduler.scheduleAtFixedRate(() => safe { sampleInfohashes() }, 7000, config.sampleIntervalMs, TimeUnit.MILLISECONDS)
    }

  def close(): Unit =
    synchronized {
      if !running then return
      running = false
      try socket.close() catch case _: Exception => ()
      scheduler.shutdownNow()
      pending.clear()
    }

  def isRunning: Boolean = running

  private def bindSocket(preferredPort: Int): DatagramSocket =
    try new DatagramSocket(preferredPort)
    catch
      case _: BindException if preferredPort != 0 =>
        new DatagramSocket(0)

  private def resolveHostPort(value: String): Option[InetSocketAddress] =
    val idx = value.lastIndexOf(':')
    if idx <= 0 then None
    else
      try
        val host = value.substring(0, idx)
        val port = value.substring(idx + 1).toInt
        Some(new InetSocketAddress(InetAddress.getByName(host), port))
      catch case _: Exception => None

  private def nextTid(): String = java.lang.Long.toString(tidCounter.incrementAndGet(), 36)

  private def send(addr: InetSocketAddress, value: BValue): Unit =
    if socket != null && !socket.isClosed then
      try
        val bytes = Bencode.encode(value)
        socket.send(new DatagramPacket(bytes, bytes.length, addr))
      catch case _: Exception => ()

  private def query(
      addr: InetSocketAddress,
      method: String,
      args: Map[String, BValue],
      onResponse: BDict => Unit = _ => ()
  ): Unit =
    if pending.size() >= config.maxPendingQueries then return
    val tid = nextTid()
    pending.put(tid, Pending(onResponse, System.currentTimeMillis() + config.queryTimeoutMs))
    val msg = BDict.of(
      "t" -> BBytes(tid),
      "y" -> BBytes("q"),
      "q" -> BBytes(method),
      "a" -> BDict(args)
    )
    send(addr, msg)

  private def respond(addr: InetSocketAddress, tid: Array[Byte], r: BDict): Unit =
    val msg = BDict.of(
      "t" -> BBytes(tid),
      "y" -> BBytes("r"),
      "r" -> r
    )
    send(addr, msg)

  private def respondError(addr: InetSocketAddress, tid: Array[Byte], code: Int, message: String): Unit =
    val msg = BDict.of(
      "t" -> BBytes(tid),
      "y" -> BBytes("e"),
      "e" -> BList(List(BInt(code), BBytes(message)))
    )
    send(addr, msg)

  private def receiveLoop(): Unit =
    val buf = new Array[Byte](65536)
    while running do
      try
        val packet = new DatagramPacket(buf, buf.length)
        socket.receive(packet)
        val data = Arrays.copyOfRange(buf, 0, packet.getLength)
        Bencode.decode(data) match
          case Right(dict: BDict) => handleMessage(dict, packet.getAddress, packet.getPort)
          case Right(_)           => ()
          case Left(_)            => ()
      catch
        case _: SocketException if !running => ()
        case _: Exception                   => ()

  private def handleMessage(dict: BDict, fromAddr: InetAddress, fromPort: Int): Unit =
    val y = dict.getString("y")
    val tid = dict.getBytes("t")
    val sender = new InetSocketAddress(fromAddr, fromPort)

    (y, tid) match
      case (Some("q"), Some(t)) =>
        val a = dict.getDict("a").getOrElse(BDict(Map.empty))
        a.getBytes("id").flatMap(NodeId.fromBytes(_).toOption).foreach { id =>
          routingTable.add(id, sender)
        }
        dict.getString("q") match
          case Some("ping") =>
            respond(sender, t, BDict.of("id" -> BBytes(selfId.bytes)))
          case Some("find_node") =>
            val target = a.getBytes("target").flatMap(NodeId.fromBytes(_).toOption).getOrElse(NodeId.random())
            val nodes = CompactCodec.encodeNodes(routingTable.nearest(target, 8).map(n => CompactCodec.NodeEntry(n.id, n.addr)))
            respond(sender, t, BDict.of("id" -> BBytes(selfId.bytes), "nodes" -> BBytes(nodes)))
          case Some("get_peers") =>
            handleGetPeersQuery(a, t, sender)
          case Some("announce_peer") =>
            handleAnnouncePeerQuery(a, t, sender)
          case Some("sample_infohashes") =>
            val target = a.getBytes("target").flatMap(NodeId.fromBytes(_).toOption).getOrElse(NodeId.random())
            val nodes = CompactCodec.encodeNodes(routingTable.nearest(target, 8).map(n => CompactCodec.NodeEntry(n.id, n.addr)))
            respond(
              sender,
              t,
              BDict.of(
                "id" -> BBytes(selfId.bytes),
                "interval" -> BInt(300),
                "num" -> BInt(0),
                "samples" -> BBytes(Array.emptyByteArray),
                "nodes" -> BBytes(nodes)
              )
            )
          case Some(other) =>
            respondError(sender, t, 204, s"Method Unknown: $other")
          case None =>
            respondError(sender, t, 203, "Protocol Error")
      case (Some("r"), Some(t)) =>
        val key = new String(t, StandardCharsets.ISO_8859_1)
        val p = pending.remove(key)
        val r = dict.getDict("r").getOrElse(BDict(Map.empty))
        r.getBytes("id").flatMap(NodeId.fromBytes(_).toOption).foreach { id =>
          routingTable.add(id, sender)
        }
        r.getBytes("nodes").foreach { nodesBytes =>
          CompactCodec.decodeNodes(nodesBytes).foreach { n =>
            routingTable.add(n.id, n.addr)
          }
        }
        if config.debug then
          val nodeCount = r.getBytes("nodes").map(b => CompactCodec.decodeNodes(b).size).getOrElse(-1)
          val valueCount = r.getList("values").map(_.size).getOrElse(-1)
          println(s"[dht] response from $sender keys=${r.entries.keys.mkString(",")} nodes=$nodeCount values=$valueCount")
        if p != null then
          try p.onResponse(r)
          catch case _: Exception => ()
      case (Some("e"), Some(t)) =>
        pending.remove(new String(t, StandardCharsets.ISO_8859_1))
      case _ => ()

  private def handleGetPeersQuery(a: BDict, tid: Array[Byte], sender: InetSocketAddress): Unit =
    a.getBytes("info_hash") match
      case Some(infoHash) if infoHash.length == 20 =>
        val target = NodeId.fromBytes(infoHash).toOption.getOrElse(NodeId.random())
        val nodes = CompactCodec.encodeNodes(
          routingTable.nearest(target, 8).map(n => CompactCodec.NodeEntry(n.id, n.addr))
        )
        val token = makeToken(sender)
        val r = BDict.of(
          "id" -> BBytes(selfId.bytes),
          "token" -> BBytes(token),
          "nodes" -> BBytes(nodes)
        )
        respond(sender, tid, r)
        val peer = PeerAddr(sender.getAddress.getHostAddress, sender.getPort)
        try listener.onInfohash(infoHash, Some(peer))
        catch case _: Exception => ()
      case _ =>
        respondError(sender, tid, 203, "Protocol Error")

  private def handleAnnouncePeerQuery(a: BDict, tid: Array[Byte], sender: InetSocketAddress): Unit =
    a.getBytes("info_hash") match
      case Some(infoHash) if infoHash.length == 20 =>
        val implied = a.getInt("implied_port").exists(_ != 0)
        val port = if implied then sender.getPort else a.getInt("port").map(_.toInt).getOrElse(sender.getPort)
        respond(sender, tid, BDict.of("id" -> BBytes(selfId.bytes)))
        if port > 0 && port <= 65535 then
          val peer = PeerAddr(sender.getAddress.getHostAddress, port)
          try listener.onInfohash(infoHash, Some(peer))
          catch case _: Exception => ()
      case _ =>
        respondError(sender, tid, 203, "Protocol Error")

  private def makeToken(sender: InetSocketAddress): Array[Byte] =
    val md = java.security.MessageDigest.getInstance("SHA-1")
    md.update(tokenSecret)
    md.update(sender.getAddress.getAddress)
    md.update(Array(((sender.getPort >> 8) & 0xff).toByte, (sender.getPort & 0xff).toByte))
    Arrays.copyOf(md.digest(), 4)

  private def bootstrap(): Unit =
    val target = NodeId.random()
    bootstrapAddrs.foreach { addr =>
      query(
        addr,
        "find_node",
        Map("id" -> BBytes(selfId.bytes), "target" -> BBytes(target.bytes)),
        r => ()
      )
    }

  private def refreshRouting(): Unit =
    val target = NodeId.random()
    val nodes = routingTable.randomNodes(16)
    nodes.foreach { n =>
      query(
        n.addr,
        "find_node",
        Map("id" -> BBytes(selfId.bytes), "target" -> BBytes(target.bytes)),
        _ => ()
      )
    }

  private def sampleInfohashes(): Unit =
    val target = NodeId.random()
    val candidates =
      if routingTable.size > 0 then routingTable.randomNodes(16)
      else Nil
    candidates.foreach { n =>
      query(
        n.addr,
        "sample_infohashes",
        Map("id" -> BBytes(selfId.bytes), "target" -> BBytes(target.bytes)),
        r =>
          r.getBytes("samples").foreach { samples =>
            var offset = 0
            while offset + 20 <= samples.length do
              val ih = Arrays.copyOfRange(samples, offset, offset + 20)
              try listener.onInfohash(ih, None)
              catch case _: Exception => ()
              offset += 20
          }
      )
    }

  /** Ask the DHT for peers of an infohash. Results arrive asynchronously through
    * `DhtListener.onPeers`. Performs a small two-round iterative lookup.
    */
  def lookupPeers(infohash: Array[Byte], initialFanout: Int = 8, depth: Int = 2): Unit =
    if infohash.length != 20 then return
    val target = NodeId.fromBytes(infohash) match
      case Right(id) => id
      case Left(_)   => return
    val visited = ConcurrentHashMap.newKeySet[String]()

    def sendGetPeers(addr: InetSocketAddress, remainingDepth: Int): Unit =
      val addrKey = s"${addr.getAddress.getHostAddress}:${addr.getPort}"
      if visited.add(addrKey) then
        query(
          addr,
          "get_peers",
          Map("id" -> BBytes(selfId.bytes), "info_hash" -> BBytes(infohash)),
          r =>
            r.getList("values").foreach { values =>
              val peers = CompactCodec.decodePeers(values)
              if peers.nonEmpty then
                try listener.onPeers(infohash, peers)
                catch case _: Exception => ()
            }
            if remainingDepth > 0 then
              r.getBytes("nodes").foreach { nodesBytes =>
                val next = CompactCodec.decodeNodes(nodesBytes)
                  .sortWith((a, b) =>
                    NodeId.compareDistance(a.id.distanceTo(target), b.id.distanceTo(target)) < 0
                  )
                  .take(4)
                next.foreach(n => sendGetPeers(n.addr, remainingDepth - 1))
              }
        )

    val fromTable = routingTable.nearest(target, initialFanout).map(_.addr)
    val initial = (fromTable ++ bootstrapAddrs).distinctBy(a => s"${a.getAddress.getHostAddress}:${a.getPort}").take(initialFanout)
    initial.foreach(addr => sendGetPeers(addr, depth))

  private def cleanupPending(): Unit =
    val now = System.currentTimeMillis()
    pending.entrySet().asScala.foreach { e =>
      if e.getValue.deadline < now then pending.remove(e.getKey, e.getValue)
    }

  private def safe(op: => Unit): Unit =
    try op
    catch case _: Exception => ()
