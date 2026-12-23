package dht.bencode

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.util.Arrays

sealed trait BValue

final case class BInt(value: Long) extends BValue

final case class BBytes(value: Array[Byte]) extends BValue:
  override def equals(other: Any): Boolean = other match
    case BBytes(o) => Arrays.equals(value, o)
    case _         => false

  override def hashCode(): Int = Arrays.hashCode(value)

  def utf8: String = new String(value, StandardCharsets.UTF_8)

object BBytes:
  def apply(s: String): BBytes = BBytes(s.getBytes(StandardCharsets.UTF_8))

final case class BList(values: List[BValue]) extends BValue

final case class BDict(entries: Map[String, BValue]) extends BValue:
  def get(key: String): Option[BValue] = entries.get(key)
  def getInt(key: String): Option[Long] = entries.get(key).collect { case BInt(v) => v }
  def getBytes(key: String): Option[Array[Byte]] = entries.get(key).collect { case BBytes(v) => v }
  def getString(key: String): Option[String] = entries.get(key).collect { case BBytes(v) => new String(v, StandardCharsets.UTF_8) }
  def getDict(key: String): Option[BDict] = entries.get(key).collect { case d: BDict => d }
  def getList(key: String): Option[List[BValue]] = entries.get(key).collect { case BList(v) => v }

object BDict:
  def of(entries: (String, BValue)*): BDict = BDict(entries.toMap)

object Bencode:
  private val Utf8 = StandardCharsets.UTF_8
  private val MaxDepth = 64

  def decode(bytes: Array[Byte]): Either[String, BValue] =
    decodePrefix(bytes).flatMap { case (v, consumed) =>
      if consumed == bytes.length then Right(v)
      else Left(s"trailing bytes after bencode value at offset $consumed")
    }

  def decodePrefix(bytes: Array[Byte]): Either[String, (BValue, Int)] =
    val parser = new Parser(bytes)
    parser.parseValue(0).map(v => (v, parser.pos))

  def encode(value: BValue): Array[Byte] =
    val out = new ByteArrayOutputStream()
    write(value, out)
    out.toByteArray

  def encodeToString(value: BValue): String = new String(encode(value), Utf8)

  private def write(value: BValue, out: ByteArrayOutputStream): Unit = value match
    case BInt(v) =>
      out.write('i')
      out.write(v.toString.getBytes(Utf8))
      out.write('e')
    case BBytes(v) =>
      out.write(v.length.toString.getBytes(Utf8))
      out.write(':')
      out.write(v)
    case BList(values) =>
      out.write('l')
      values.foreach(write(_, out))
      out.write('e')
    case BDict(entries) =>
      out.write('d')
      val sorted = entries.toList.sortWith { case ((ka, _), (kb, _)) =>
        Arrays.compare(ka.getBytes(Utf8), kb.getBytes(Utf8)) < 0
      }
      sorted.foreach { case (k, v) =>
        val kb = k.getBytes(Utf8)
        out.write(kb.length.toString.getBytes(Utf8))
        out.write(':')
        out.write(kb)
        write(v, out)
      }
      out.write('e')

  private final class Parser(bytes: Array[Byte]):
    var pos: Int = 0

    private def fail(msg: String): Left[String, Nothing] = Left(s"$msg at offset $pos")

    def parseValue(depth: Int): Either[String, BValue] =
      if depth > MaxDepth then fail(s"maximum nesting depth $MaxDepth exceeded")
      else if pos >= bytes.length then fail("unexpected end of input")
      else
        bytes(pos) match
          case 'i' => parseInt()
          case 'l' => parseList(depth)
          case 'd' => parseDict(depth)
          case c if c >= '0' && c <= '9' => parseBytes()
          case c => fail(s"unexpected byte '${c.toChar}'")

    private def parseBytes(): Either[String, BBytes] =
      parseLength() match
        case Left(e) => Left(e)
        case Right(len) =>
          if len < 0 || len > bytes.length - pos then fail(s"string length $len exceeds input")
          else
            val slice = Arrays.copyOfRange(bytes, pos, pos + len.toInt)
            pos += len.toInt
            Right(BBytes(slice))

    private def parseLength(): Either[String, Long] =
      val start = pos
      while pos < bytes.length && bytes(pos) >= '0' && bytes(pos) <= '9' do pos += 1
      if start == pos then fail("expected string length")
      else if pos >= bytes.length || bytes(pos) != ':' then fail("expected ':' after string length")
      else
        val raw = new String(bytes, start, pos - start, Utf8)
        if raw.length > 1 && raw.charAt(0) == '0' then fail("leading zero in string length")
        else
          pos += 1
          try Right(raw.toLong)
          catch case _: NumberFormatException => fail("string length out of range")

    private def parseInt(): Either[String, BInt] =
      pos += 1 // skip 'i'
      val start = pos
      if pos < bytes.length && (bytes(pos) == '-' || bytes(pos) == '+') then pos += 1
      val digitsStart = pos
      while pos < bytes.length && bytes(pos) >= '0' && bytes(pos) <= '9' do pos += 1
      if pos >= bytes.length || bytes(pos) != 'e' then fail("unterminated integer")
      else if digitsStart == pos then fail("empty integer")
      else
        val raw = new String(bytes, start, pos - start, Utf8)
        if raw.startsWith("+") || raw.startsWith("-0") && raw.length > 2 || raw == "-0" || raw.length > 1 && raw.startsWith("0") then
          fail("invalid integer encoding")
        else
          pos += 1 // skip 'e'
          try Right(BInt(raw.toLong))
          catch case _: NumberFormatException => fail("integer out of range")

    private def parseList(depth: Int): Either[String, BList] =
      pos += 1 // skip 'l'
      val buf = List.newBuilder[BValue]
      while pos < bytes.length && bytes(pos) != 'e' do
        parseValue(depth + 1) match
          case Left(e)  => return Left(e)
          case Right(v) => buf += v
      if pos >= bytes.length then fail("unterminated list")
      else
        pos += 1
        Right(BList(buf.result()))

    private def parseDict(depth: Int): Either[String, BDict] =
      pos += 1 // skip 'd'
      val buf = Map.newBuilder[String, BValue]
      while pos < bytes.length && bytes(pos) != 'e' do
        if pos >= bytes.length || !(bytes(pos) >= '0' && bytes(pos) <= '9') then
          return fail("dictionary key must be a byte string")
        parseBytes() match
          case Left(e) => return Left(e)
          case Right(key) =>
            val keyStr = new String(key.value, Utf8)
            parseValue(depth + 1) match
              case Left(e)  => return Left(e)
              case Right(v) => buf += (keyStr -> v)
      if pos >= bytes.length then fail("unterminated dictionary")
      else
        pos += 1
        Right(BDict(buf.result()))
