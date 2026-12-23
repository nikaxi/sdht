package dht.pipeline

import java.net.InetAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

final case class CidrRange(network: Array[Byte], prefix: Int):
  def contains(addr: Array[Byte]): Boolean =
    if addr.length != network.length then false
    else
      val fullBytes = prefix / 8
      var i = 0
      while i < fullBytes do
        if addr(i) != network(i) then return false
        i += 1
      val rem = prefix % 8
      if rem == 0 then true
      else
        val mask = (0xff << (8 - rem)) & 0xff
        (addr(fullBytes) & mask) == (network(fullBytes) & mask)

object CidrRange:
  def parse(line: String): Option[CidrRange] =
    val s = line.trim
    if s.isEmpty || s.startsWith("#") then None
    else
      try
        val (ipPart, prefixOpt) =
          if s.contains("/") then
            val idx = s.indexOf('/')
            (s.substring(0, idx), Some(s.substring(idx + 1).toInt))
          else if s.endsWith(".") then
            val parts = s.dropRight(1).split("\\.").length
            (s + "0", Some(parts * 8))
          else (s, None)
        val addr = InetAddress.getByName(ipPart).getAddress
        val bits = addr.length * 8
        val prefix = prefixOpt.getOrElse(bits)
        if prefix < 0 || prefix > bits then None
        else Some(CidrRange(addr, prefix))
      catch case _: Exception => None

/** Filters peer addresses using a private-network policy and an optional
  * blocklist (IPs, `a.b.c.` prefixes or CIDR ranges).
  */
final class PeerFilter(filterPrivate: Boolean, blocked: List[CidrRange]):
  def allow(host: String): Boolean =
    try
      val addr = InetAddress.getByName(host)
      if filterPrivate && isPrivate(addr) then false
      else !blocked.exists(_.contains(addr.getAddress))
    catch case _: Exception => false

  private def isPrivate(addr: InetAddress): Boolean =
    addr.isLoopbackAddress ||
      addr.isSiteLocalAddress ||
      addr.isLinkLocalAddress ||
      addr.isAnyLocalAddress ||
      addr.isMulticastAddress ||
      isUniqueLocalV6(addr)

  private def isUniqueLocalV6(addr: InetAddress): Boolean =
    val b = addr.getAddress
    b.length == 16 && (b(0) & 0xfe) == 0xfc

object PeerFilter:
  def loadBlocklist(path: Path): List[CidrRange] =
    if !Files.exists(path) then Nil
    else
      Files.readAllLines(path, StandardCharsets.UTF_8).asScala.toList.flatMap(CidrRange.parse)

  def apply(filterPrivate: Boolean, blocklistFile: Option[Path]): PeerFilter =
    new PeerFilter(filterPrivate, blocklistFile.map(loadBlocklist).getOrElse(Nil))

/** Simple evenly-spaced rate limiter (requests per second). Values <= 0 mean
  * unlimited.
  */
final class RateLimiter(maxPerSecond: Int):
  private val intervalNanos: Long =
    if maxPerSecond <= 0 then 0L else 1_000_000_000L / maxPerSecond
  private var nextFreeNanos: Long = System.nanoTime()

  def acquire(): Unit =
    if intervalNanos > 0 then
      val scheduled = synchronized {
        val now = System.nanoTime()
        val at = math.max(now, nextFreeNanos)
        nextFreeNanos = at + intervalNanos
        at
      }
      val sleepNanos = scheduled - System.nanoTime()
      if sleepNanos > 0 then
        try Thread.sleep(sleepNanos / 1_000_000L, (sleepNanos % 1_000_000L).toInt)
        catch case _: InterruptedException => Thread.currentThread().interrupt()
