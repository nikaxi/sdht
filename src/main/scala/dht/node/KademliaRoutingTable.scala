package dht.node

import java.net.InetSocketAddress

/** Classic Kademlia routing table with 160 k-buckets.
  *
  * Bucket `i` (0 <= i < 160) holds nodes whose XOR distance to `localId` has
  * its highest set bit at bit position `159 - i`, i.e. nodes grouped by the
  * length of their common binary prefix with the local node. Each active
  * bucket holds at most `bucketSize` (k) nodes ordered from least to most
  * recently seen. When a bucket is full, new nodes are kept in a bounded
  * replacement list; removing an active node promotes the most recently seen
  * replacement.
  */
final class KademliaRoutingTable(
    localId: NodeId,
    bucketSize: Int = 20,
    replacementSize: Int = 20
) extends RoutingTable:
  require(bucketSize > 0, "bucketSize must be positive")
  require(replacementSize >= 0, "replacementSize must be non-negative")

  private val BucketCount = 160

  private final class Bucket:
    /** Order: oldest (least recently seen) first, newest last. */
    val nodes = scala.collection.mutable.ArrayBuffer.empty[NodeInfo]
    val replacements = scala.collection.mutable.ArrayBuffer.empty[NodeInfo]

  private val buckets: Array[Bucket] = Array.fill(BucketCount)(new Bucket)

  override def size: Int = synchronized {
    var total = 0
    var i = 0
    while i < BucketCount do
      total += buckets(i).nodes.size
      i += 1
    total
  }

  override def add(id: NodeId, addr: InetSocketAddress): Unit =
    if id == null || addr == null || addr.getPort <= 0 || id.sameAs(localId) then return
    val index = bucketIndex(id)
    if index < 0 then return
    val info = NodeInfo(id, addr, System.currentTimeMillis())
    synchronized {
      val bucket = buckets(index)
      val activePos = indexOf(bucket.nodes, id)
      if activePos >= 0 then
        // Refresh existing node and move it to the most-recent end.
        bucket.nodes.remove(activePos)
        bucket.nodes += info
      else
        removeIfPresent(bucket.replacements, id)
        if bucket.nodes.size < bucketSize then
          bucket.nodes += info
        else
          bucket.replacements += info
          if bucket.replacements.size > replacementSize then
            bucket.replacements.remove(0)
    }

  override def touch(id: NodeId, addr: InetSocketAddress): Unit = add(id, addr)

  override def remove(id: NodeId): Unit =
    if id == null then return
    val index = bucketIndex(id)
    if index < 0 then return
    synchronized {
      val bucket = buckets(index)
      removeIfPresent(bucket.nodes, id)
      removeIfPresent(bucket.replacements, id)
      if bucket.nodes.size < bucketSize && bucket.replacements.nonEmpty then
        bucket.nodes += bucket.replacements.remove(bucket.replacements.size - 1)
    }

  override def nearest(target: NodeId, limit: Int): List[NodeInfo] =
    if limit <= 0 then Nil
    else
      all
        .sortWith((a, b) =>
          NodeId.compareDistance(a.id.distanceTo(target), b.id.distanceTo(target)) < 0
        )
        .take(limit)

  override def randomNodes(limit: Int): List[NodeInfo] =
    if limit <= 0 then Nil
    else
      val nodes = all
      if nodes.size <= limit then nodes
      else new scala.util.Random().shuffle(nodes).take(limit)

  override def all: List[NodeInfo] = synchronized {
    val out = List.newBuilder[NodeInfo]
    var i = 0
    while i < BucketCount do
      out ++= buckets(i).nodes
      i += 1
    out.result()
  }

  /** Number of buckets that currently contain at least one active node. */
  def nonEmptyBuckets: Int = synchronized {
    var count = 0
    var i = 0
    while i < BucketCount do
      if buckets(i).nodes.nonEmpty then count += 1
      i += 1
    count
  }

  /** Bucket index is the number of leading bits shared with `localId`. */
  private def bucketIndex(id: NodeId): Int =
    var i = 0
    while i < 20 do
      val diff = (localId.bytes(i) ^ id.bytes(i)) & 0xff
      if diff != 0 then return i * 8 + (Integer.numberOfLeadingZeros(diff) - 24)
      i += 1
    -1

  private def indexOf(buffer: scala.collection.mutable.ArrayBuffer[NodeInfo], id: NodeId): Int =
    var i = 0
    while i < buffer.size do
      if buffer(i).id.sameAs(id) then return i
      i += 1
    -1

  private def removeIfPresent(
      buffer: scala.collection.mutable.ArrayBuffer[NodeInfo],
      id: NodeId
  ): Unit =
    val pos = indexOf(buffer, id)
    if pos >= 0 then buffer.remove(pos)
