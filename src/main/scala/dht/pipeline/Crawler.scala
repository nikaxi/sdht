package dht.pipeline

import dht.metadata.{MetadataFetcher, TorrentInfo}
import dht.node.*
import dht.store.MetadataStore

import java.net.{InetAddress, InetSocketAddress}
import java.nio.file.Path
import java.util.concurrent.{ArrayBlockingQueue, ConcurrentHashMap, ConcurrentLinkedDeque, Executors, ScheduledExecutorService, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.jdk.CollectionConverters.*

final case class CrawlerConfig(
    dataDir: Path,
    dht: DhtConfig = DhtConfig(),
    maxConcurrentFetches: Int = 64,
    queueCapacity: Int = 4096,
    fetchTimeoutMs: Int = 8000,
    maxMetadataSize: Int = MetadataFetcher.DefaultMaxMetadataSize,
    maxPeersPerInfohash: Int = 8,
    maxAttemptsPerInfohash: Int = 3,
    maxPeerCachePerInfohash: Int = 32,
    exhaustedCacheSize: Int = 200000,
    retryDelayMs: Long = 3000,
    statsIntervalMs: Long = 10000,
    activeLookupFanout: Int = 8,
    skipPrivate: Boolean = true,
    filterPrivatePeers: Boolean = true,
    blocklistFile: Option[Path] = None,
    maxPeersPerIp: Int = 4,
    maxConnectionsPerSecond: Int = 200
)

final case class FetchJob(hex: String, infohash: Array[Byte], attempt: Int)

final case class CrawlerStats(
    discovered: Long,
    peers: Long,
    fetched: Long,
    failed: Long,
    skippedPrivate: Long,
    known: Int,
    pending: Int,
    queue: Int,
    dhtNodes: Int,
    udpPort: Int,
    running: Boolean
)

final class Crawler(val config: CrawlerConfig) extends DhtListener:
  val store = new MetadataStore(config.dataDir)
  private val peerCache = new ConcurrentHashMap[String, ConcurrentLinkedDeque[PeerAddr]]()
  private val pending = ConcurrentHashMap.newKeySet[String]()
  private val fetched = ConcurrentHashMap.newKeySet[String]()
  private val exhausted = new BoundedSet(config.exhaustedCacheSize)
  private val queue = new ArrayBlockingQueue[FetchJob](config.queueCapacity)
  private val filter = PeerFilter(config.filterPrivatePeers, config.blocklistFile)
  private val rateLimiter = new RateLimiter(config.maxConnectionsPerSecond)
  private val activeByIp = new ConcurrentHashMap[String, AtomicInteger]()

  private val discoveredTotal = new AtomicLong(0)
  private val peersAdded = new AtomicLong(0)
  private val fetchSuccess = new AtomicLong(0)
  private val fetchFailures = new AtomicLong(0)
  private val skippedPrivate = new AtomicLong(0)

  @volatile private var running = false
  private var workers: List[Thread] = Nil
  private var scheduler: ScheduledExecutorService = null

  val dhtNode: DhtNode = new DhtNode(config.dht, this)

  store.knownInfohashes.asScala.foreach(fetched.add)

  def start(): Unit =
    synchronized {
      if running then return
      running = true
      dhtNode.start()
      scheduler = Executors.newSingleThreadScheduledExecutor(r => {
        val t = new Thread(r, "crawler-scheduler")
        t.setDaemon(true)
        t
      })
      workers = (0 until config.maxConcurrentFetches).map { i =>
        val t = new Thread(() => workerLoop(i), s"metadata-fetcher-$i")
        t.setDaemon(true)
        t.start()
        t
      }.toList
      scheduler.scheduleAtFixedRate(() => printStats(), config.statsIntervalMs, config.statsIntervalMs, TimeUnit.MILLISECONDS)
      println(s"[crawler] started: udpPort=${dhtNode.localPort} nodeId=${dhtNode.selfId.hex} dataDir=${config.dataDir}")
    }

  def stop(): Unit =
    synchronized {
      if !running then return
      running = false
      dhtNode.close()
      if scheduler != null then scheduler.shutdownNow()
      workers.foreach(_.interrupt())
    }

  override def onInfohash(infohash: Array[Byte], peer: Option[PeerAddr]): Unit =
    if infohash == null || infohash.length != 20 then return
    val hex = NodeId.toHex(infohash)
    if fetched.contains(hex) || exhausted.contains(hex) then return
    discoveredTotal.incrementAndGet()
    peer.foreach(p => addPeer(hex, p))
    if pending.add(hex) then
      val job = FetchJob(hex, java.util.Arrays.copyOf(infohash, 20), 0)
      if !queue.offer(job) then pending.remove(hex)

  override def onPeers(infohash: Array[Byte], peers: List[PeerAddr]): Unit =
    if infohash == null || infohash.length != 20 then return
    val hex = NodeId.toHex(infohash)
    if fetched.contains(hex) || exhausted.contains(hex) then return
    peers.foreach(p => addPeer(hex, p))

  private def addPeer(hex: String, peer: PeerAddr): Unit =
    if peer == null || peer.port <= 0 || peer.port > 65535 then return
    if !filter.allow(peer.host) then return
    val deque = peerCache.computeIfAbsent(hex, _ => new ConcurrentLinkedDeque[PeerAddr]())
    deque.synchronized {
      val key = peer.key
      val exists = deque.iterator().asScala.exists(_.key == key)
      if !exists then
        deque.addLast(peer)
        peersAdded.incrementAndGet()
        while deque.size() > config.maxPeerCachePerInfohash do deque.pollFirst()
    }

  private def acquireIp(ip: String): Boolean =
    val counter = activeByIp.computeIfAbsent(ip, _ => new AtomicInteger(0))
    var acquired = false
    var done = false
    while !done do
      val cur = counter.get()
      if cur >= config.maxPeersPerIp then done = true
      else if counter.compareAndSet(cur, cur + 1) then
        acquired = true
        done = true
    acquired

  private def releaseIp(ip: String): Unit =
    activeByIp.computeIfPresent(
      ip,
      (_, counter) => if counter.decrementAndGet() <= 0 then null else counter
    )

  private def workerLoop(index: Int): Unit =
    while running do
      try
        val job = queue.poll(500, TimeUnit.MILLISECONDS)
        if job != null then processJob(job)
      catch
        case _: InterruptedException => ()
        case e: Exception =>
          println(s"[crawler] worker-$index error: ${e.getClass.getSimpleName}: ${e.getMessage}")

  private def processJob(job: FetchJob): Unit =
    try
      if !running then return
      if fetched.contains(job.hex) || exhausted.contains(job.hex) then
        pending.remove(job.hex)
        return
      val deque = peerCache.get(job.hex)
      val peers = if deque == null then Nil else deque.synchronized {
        deque.iterator().asScala.toList.take(config.maxPeersPerInfohash)
      }
      if peers.isEmpty then
        dhtNode.lookupPeers(job.infohash, config.activeLookupFanout)
        scheduleRetry(job)
        return

      var success = false
      var fatal = false
      val it = peers.iterator
      while it.hasNext && !success && !fatal do
        val peer = it.next()
        if !filter.allow(peer.host) then
          removePeer(job.hex, peer)
        else if !acquireIp(peer.host) then
          ()
        else
          try
            rateLimiter.acquire()
            val result =
              try
                MetadataFetcher.fetchWithPeers(
                  new InetSocketAddress(InetAddress.getByName(peer.host), peer.port),
                  job.infohash,
                  config.fetchTimeoutMs,
                  config.maxMetadataSize,
                  pex => pex.foreach(p => addPeer(job.hex, p))
                )
              catch case e: Exception => Left(s"${e.getClass.getSimpleName}: ${e.getMessage}")

            result match
              case Right(fetchResult) =>
                val raw = fetchResult.rawInfo
                TorrentInfo.parse(raw) match
                  case Left(err) =>
                    println(s"[crawler] invalid metadata for ${job.hex}: $err")
                    fatal = true
                  case Right(info) =>
                    if info.isPrivate && config.skipPrivate then
                      skippedPrivate.incrementAndGet()
                      exhausted.add(job.hex)
                      pending.remove(job.hex)
                      success = true
                    else
                      try
                        val stored = store.save(job.infohash, raw, info, "dht")
                        if stored then
                          fetchSuccess.incrementAndGet()
                          fetched.add(job.hex)
                          pending.remove(job.hex)
                          println(
                            s"[fetched] ${job.hex} name=${info.name} size=${info.totalSize} files=${info.files.size}"
                          )
                        else
                          fetched.add(job.hex)
                          pending.remove(job.hex)
                        success = true
                      catch
                        case e: Exception =>
                          println(s"[crawler] store error for ${job.hex}: ${e.getMessage}")
                          fatal = true
              case Left(err) =>
                removePeer(job.hex, peer)
          finally releaseIp(peer.host)
      if !success && !fatal then scheduleRetry(job)
      else if fatal then
        fetchFailures.incrementAndGet()
        exhausted.add(job.hex)
        pending.remove(job.hex)
    catch
      case e: Exception =>
        println(s"[crawler] processJob error for ${job.hex}: ${e.getClass.getSimpleName}: ${e.getMessage}")
        pending.remove(job.hex)

  private def removePeer(hex: String, peer: PeerAddr): Unit =
    val deque = peerCache.get(hex)
    if deque != null then deque.synchronized {
      deque.removeIf(p => p.key == peer.key)
    }

  private def scheduleRetry(job: FetchJob): Unit =
    if job.attempt + 1 >= config.maxAttemptsPerInfohash then
      exhausted.add(job.hex)
      pending.remove(job.hex)
      fetchFailures.incrementAndGet()
    else
      val next = job.copy(attempt = job.attempt + 1)
      try
        scheduler.schedule(
          new Runnable {
            override def run(): Unit =
              if running then
                if fetched.contains(next.hex) || exhausted.contains(next.hex) then pending.remove(next.hex)
                else if !queue.offer(next) then pending.remove(next.hex)
          },
          config.retryDelayMs,
          TimeUnit.MILLISECONDS
        )
      catch case _: Exception => pending.remove(job.hex)

  def snapshot: CrawlerStats = CrawlerStats(
    discovered = discoveredTotal.get(),
    peers = peersAdded.get(),
    fetched = fetchSuccess.get(),
    failed = fetchFailures.get(),
    skippedPrivate = skippedPrivate.get(),
    known = store.count,
    pending = pending.size(),
    queue = queue.size(),
    dhtNodes = dhtNode.routingTable.size,
    udpPort = dhtNode.localPort,
    running = running
  )

  private def printStats(): Unit =
    val s = snapshot
    println(
      s"[stats] discovered=${s.discovered} peers=${s.peers} " +
        s"fetched=${s.fetched} failed=${s.failed} skippedPrivate=${s.skippedPrivate} " +
        s"known=${s.known} pending=${s.pending} queue=${s.queue} " +
        s"dhtNodes=${s.dhtNodes}"
    )

private final class BoundedSet(maxSize: Int):
  private val map = new java.util.LinkedHashMap[String, java.lang.Boolean](16, 0.75f, true)

  def add(key: String): Boolean = synchronized {
    val existed = map.containsKey(key)
    map.put(key, java.lang.Boolean.TRUE)
    while map.size() > maxSize do
      val it = map.entrySet().iterator()
      if it.hasNext then
        it.next()
        it.remove()
    !existed
  }

  def contains(key: String): Boolean = synchronized {
    map.get(key) != null
  }
