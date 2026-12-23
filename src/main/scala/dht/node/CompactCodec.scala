package dht.node

import dht.bencode.{BBytes, Bencode}

import java.net.{InetAddress, InetSocketAddress}
import java.nio.ByteBuffer
import java.util.Arrays
import scala.jdk.CollectionConverters.*

final case class PeerAddr(host: String, port: Int):
  def socketAddress: InetSocketAddress = new InetSocketAddress(InetAddress.getByName(host), port)
  def key: String = s"$host:$port"

  override def toString: String = key

object CompactCodec:
  final case class NodeEntry(id: NodeId, addr: InetSocketAddress)

  def decodeNodes(bytes: Array[Byte]): List[NodeEntry] =
    val out = List.newBuilder[NodeEntry]
    var offset = 0
    while offset + 26 <= bytes.length do
      val idBytes = Arrays.copyOfRange(bytes, offset, offset + 20)
      NodeId.fromBytes(idBytes).foreach { id =>
        val ip = new Array[Byte](4)
        System.arraycopy(bytes, offset + 20, ip, 0, 4)
        val port = ((bytes(offset + 24) & 0xff) << 8) | (bytes(offset + 25) & 0xff)
        if port > 0 then
          out += NodeEntry(id, new InetSocketAddress(InetAddress.getByAddress(ip), port))
      }
      offset += 26
    out.result()

  def encodeNodes(entries: List[NodeEntry]): Array[Byte] =
    val buf = ByteBuffer.allocate(entries.size * 26)
    entries.foreach { e =>
      val addr = e.addr.getAddress
      val ip = addr match
        case v4 if v4.getAddress.length == 4 => v4.getAddress
        case v6 if v6.getAddress.length == 16 => Arrays.copyOfRange(v6.getAddress, 12, 16)
        case _ => Array[Byte](0, 0, 0, 0)
      buf.put(e.id.bytes)
      buf.put(ip)
      buf.putShort(e.addr.getPort.toShort)
    }
    buf.array()

  def decodePeer(bytes: Array[Byte]): Option[PeerAddr] =
    if bytes.length == 6 then
      val ip = Arrays.copyOfRange(bytes, 0, 4)
      val port = ((bytes(4) & 0xff) << 8) | (bytes(5) & 0xff)
      if port > 0 then Some(PeerAddr(InetAddress.getByAddress(ip).getHostAddress, port))
      else None
    else if bytes.length == 18 then
      val ip = Arrays.copyOfRange(bytes, 0, 16)
      val port = ((bytes(16) & 0xff) << 8) | (bytes(17) & 0xff)
      if port > 0 then Some(PeerAddr(InetAddress.getByAddress(ip).getHostAddress, port))
      else None
    else None

  def decodePeers(values: List[dht.bencode.BValue]): List[PeerAddr] =
    values.collect { case BBytes(b) => decodePeer(b) }.flatten

  def encodePeer(peer: PeerAddr): Option[Array[Byte]] =
    try
      val addr = InetAddress.getByName(peer.host).getAddress
      if addr.length == 4 && peer.port > 0 && peer.port <= 65535 then
        Some(addr ++ Array(((peer.port >> 8) & 0xff).toByte, (peer.port & 0xff).toByte))
      else None
    catch case _: Exception => None

  def encodeCompactNode(id: NodeId, addr: InetSocketAddress): Array[Byte] =
    encodeNodes(List(NodeEntry(id, addr)))
