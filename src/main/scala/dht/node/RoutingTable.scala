package dht.node

import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

final case class NodeInfo(id: NodeId, addr: InetSocketAddress, lastSeen: Long)

/** Selects which routing table implementation the DHT node uses. */
enum RoutingTableType:
  case Simple, Kademlia

/** Common contract for routing table implementations. Implementations must be
  * safe for concurrent use by the UDP receiver and scheduled maintenance tasks.
  */
trait RoutingTable:
  def size: Int

  def add(id: NodeId, addr: InetSocketAddress): Unit

  def remove(id: NodeId): Unit

  def touch(id: NodeId, addr: InetSocketAddress): Unit

  def nearest(target: NodeId, limit: Int): List[NodeInfo]

  def randomNodes(limit: Int): List[NodeInfo]

  def all: List[NodeInfo]

/** A bounded flat routing table. It keeps the most recently seen nodes and can
  * return nodes closest to a target according to XOR distance.
  *
  * For a crawler this simple table is sufficient and avoids the complexity of
  * per-bucket replacement policies while still preserving Kademlia semantics
  * for nearest-node lookups.
  */
final class SimpleRoutingTable(maxNodes: Int = 512) extends RoutingTable:
  private val nodes = new ConcurrentHashMap[String, NodeInfo]()

  def size: Int = nodes.size()

  def add(id: NodeId, addr: InetSocketAddress): Unit =
    if addr != null && addr.getPort > 0 then
      val now = System.currentTimeMillis()
      nodes.put(id.hex, NodeInfo(id, addr, now))
      if nodes.size() > maxNodes then evictOldest()

  def remove(id: NodeId): Unit = nodes.remove(id.hex)

  def touch(id: NodeId, addr: InetSocketAddress): Unit =
    nodes.computeIfPresent(id.hex, (_, info) => info.copy(addr = addr, lastSeen = System.currentTimeMillis()))
    if !nodes.containsKey(id.hex) then add(id, addr)

  def nearest(target: NodeId, limit: Int): List[NodeInfo] =
    nodes.values().asScala.toList
      .sortWith((a, b) =>
        NodeId.compareDistance(a.id.distanceTo(target), b.id.distanceTo(target)) < 0
      )
      .take(limit)

  def randomNodes(limit: Int): List[NodeInfo] =
    val all = nodes.values().asScala.toList
    if all.size <= limit then all
    else
      val rnd = new scala.util.Random()
      rnd.shuffle(all).take(limit)

  def all: List[NodeInfo] = nodes.values().asScala.toList

  private def evictOldest(): Unit =
    val oldest = nodes.values().asScala.toList.minByOption(_.lastSeen)
    oldest.foreach(info => nodes.remove(info.id.hex, info))
