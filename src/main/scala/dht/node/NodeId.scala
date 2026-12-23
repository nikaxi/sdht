package dht.node

import java.security.SecureRandom
import java.util.Arrays

final class NodeId private (val bytes: Array[Byte]):
  def length: Int = bytes.length

  def xor(other: NodeId): Array[Byte] =
    val out = new Array[Byte](20)
    var i = 0
    while i < 20 do
      out(i) = (bytes(i) ^ other.bytes(i)).toByte
      i += 1
    out

  def distanceTo(other: NodeId): Array[Byte] = xor(other)

  def hex: String = NodeId.toHex(bytes)

  def sameAs(other: NodeId): Boolean = Arrays.equals(bytes, other.bytes)

  override def equals(other: Any): Boolean = other match
    case o: NodeId => Arrays.equals(bytes, o.bytes)
    case _         => false

  override def hashCode(): Int = Arrays.hashCode(bytes)

  override def toString: String = hex

object NodeId:
  private val rng = new SecureRandom()
  private val Hex = "0123456789abcdef".toCharArray

  def random(): NodeId =
    val b = new Array[Byte](20)
    rng.nextBytes(b)
    new NodeId(b)

  def fromBytes(bytes: Array[Byte]): Either[String, NodeId] =
    if bytes.length != 20 then Left(s"node id must be 20 bytes, got ${bytes.length}")
    else Right(new NodeId(Arrays.copyOf(bytes, bytes.length)))

  def fromHex(hex: String): Either[String, NodeId] =
    if hex.length != 40 then Left(s"node id hex must be 40 chars, got ${hex.length}")
    else
      try
        val b = new Array[Byte](20)
        var i = 0
        while i < 20 do
          b(i) = Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16).toByte
          i += 1
        Right(new NodeId(b))
      catch case e: NumberFormatException => Left(s"invalid node id hex: ${e.getMessage}")

  def toHex(bytes: Array[Byte]): String =
    val out = new StringBuilder(bytes.length * 2)
    bytes.foreach { b =>
      out.append(Hex((b >> 4) & 0x0f))
      out.append(Hex(b & 0x0f))
    }
    out.toString

  /** Unsigned lexicographic comparison of XOR distances. */
  def compareDistance(a: Array[Byte], b: Array[Byte]): Int =
    var i = 0
    while i < a.length do
      val x = a(i) & 0xff
      val y = b(i) & 0xff
      if x != y then return Integer.compare(x, y)
      i += 1
    0
