package dht.metadata

import dht.bencode.*
import dht.node.{CompactCodec, PeerAddr}

import java.io.{DataInputStream, DataOutputStream, EOFException, OutputStream}
import java.net.{InetSocketAddress, Socket, SocketTimeoutException}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.Arrays
import java.util.concurrent.ThreadLocalRandom
import scala.collection.mutable.ArrayBuffer

final case class FetchResult(rawInfo: Array[Byte], pexPeers: Vector[PeerAddr])

/** Minimal BEP 9 / BEP 10 client: fetches a torrent info dict from a peer
  * without downloading any piece data. Also listens for BEP 11 PEX messages
  * from the peer to discover additional peers in the same swarm.
  */
object MetadataFetcher:
  val UtMetadataId: Int = 1
  val UtPexId: Int = 2
  val MetadataPieceSize: Int = 16384
  val DefaultMaxMetadataSize: Int = 8 * 1024 * 1024
  private val MaxMessageSize: Int = 256 * 1024
  private val ProtocolName = "BitTorrent protocol".getBytes(StandardCharsets.US_ASCII)

  def fetch(
      peer: InetSocketAddress,
      infohash: Array[Byte],
      timeoutMs: Int = 8000,
      maxMetadataSize: Int = DefaultMaxMetadataSize
  ): Either[String, Array[Byte]] =
    fetchWithPeers(peer, infohash, timeoutMs, maxMetadataSize).map(_.rawInfo)

  def fetchWithPeers(
      peer: InetSocketAddress,
      infohash: Array[Byte],
      timeoutMs: Int = 8000,
      maxMetadataSize: Int = DefaultMaxMetadataSize,
      onPexPeers: List[PeerAddr] => Unit = _ => ()
  ): Either[String, FetchResult] =
    if infohash.length != 20 then return Left("infohash must be 20 bytes")
    val socket = new Socket()
    try
      socket.connect(peer, timeoutMs)
      socket.setSoTimeout(timeoutMs)
      val out = new DataOutputStream(socket.getOutputStream)
      val in = new DataInputStream(socket.getInputStream)
      fetchOnConnection(in, out, infohash, maxMetadataSize, onPexPeers)
    catch
      case _: SocketTimeoutException => Left("timeout")
      case e: EOFException           => Left(s"connection closed: ${e.getMessage}")
      case e: Exception              => Left(s"${e.getClass.getSimpleName}: ${e.getMessage}")
    finally
      try socket.close() catch case _: Exception => ()

  private def fetchOnConnection(
      in: DataInputStream,
      out: DataOutputStream,
      infohash: Array[Byte],
      maxMetadataSize: Int,
      onPexPeers: List[PeerAddr] => Unit
  ): Either[String, FetchResult] =
    out.write(buildHandshake(infohash))
    out.flush()

    val peerHandshake = new Array[Byte](68)
    in.readFully(peerHandshake)
    if peerHandshake(0) != 19 || !Arrays.equals(peerHandshake, 1, 20, ProtocolName, 0, 19) then
      return Left("invalid BitTorrent handshake")
    if !Arrays.equals(peerHandshake, 28, 48, infohash, 0, 20) then
      return Left("peer handshake infohash mismatch")
    if (peerHandshake(25) & 0x10) == 0 then
      return Left("peer does not support extension protocol")

    val extHandshake = BDict.of(
      "m" -> BDict.of(
        "ut_metadata" -> BInt(UtMetadataId),
        "ut_pex" -> BInt(UtPexId)
      ),
      "v" -> BBytes("scala-dht/0.1")
    )
    sendExtensionMessage(out, 0, Bencode.encode(extHandshake))

    var peerMetadataId: Option[Int] = None
    var metadataSize: Int = -1
    var pieces: Array[Array[Byte]] = null
    var received = 0
    val pexPeers = ArrayBuffer.empty[PeerAddr]

    while true do
      val length =
        try in.readInt()
        catch case _: EOFException => return Left("connection closed while reading message length")
      if length == 0 then ()
      else if length < 2 || length > MaxMessageSize then return Left(s"invalid message length $length")
      else
        val payload = new Array[Byte](length)
        in.readFully(payload)
        val msgId = payload(0) & 0xff
        val extId = payload(1) & 0xff
        if msgId == 20 then
          if extId == 0 then
            Bencode.decode(Arrays.copyOfRange(payload, 2, payload.length)) match
              case Left(e) => return Left(s"invalid extension handshake: $e")
              case Right(d: BDict) =>
                val m = d.getDict("m").getOrElse(BDict(Map.empty))
                m.getInt("ut_metadata").foreach(v => peerMetadataId = Some(v.toInt))
                d.getInt("metadata_size").foreach(v => metadataSize = v.toInt)
                if peerMetadataId.isEmpty || peerMetadataId.contains(0) then
                  return Left("peer does not support ut_metadata")
                if metadataSize <= 0 || metadataSize > maxMetadataSize then
                  return Left(s"invalid metadata_size $metadataSize")
                val pieceCount = (metadataSize + MetadataPieceSize - 1) / MetadataPieceSize
                if pieceCount > 4096 then return Left(s"too many metadata pieces: $pieceCount")
                pieces = new Array[Array[Byte]](pieceCount)
                received = 0
                val id = peerMetadataId.get
                var i = 0
                while i < pieceCount do
                  val req = BDict.of(
                    "msg_type" -> BInt(0),
                    "piece" -> BInt(i),
                    "total_size" -> BInt(metadataSize)
                  )
                  sendExtensionMessage(out, id, Bencode.encode(req))
                  i += 1
              case Right(_) => return Left("extension handshake is not a dictionary")
          else if extId == UtPexId then
            val rest = Arrays.copyOfRange(payload, 2, payload.length)
            Bencode.decode(rest) match
              case Right(d: BDict) =>
                val addedV4 = d.getBytes("added").toList.flatMap(chunks(_, 6))
                val addedV6 = d.getBytes("added6").toList.flatMap(chunks(_, 18))
                val peers = (addedV4 ++ addedV6).flatMap(CompactCodec.decodePeer)
                if peers.nonEmpty then
                  pexPeers ++= peers
                  try onPexPeers(peers)
                  catch case _: Exception => ()
              case _ => ()
          else if extId == UtMetadataId && pieces != null then
            val rest = Arrays.copyOfRange(payload, 2, payload.length)
            Bencode.decodePrefix(rest) match
              case Left(e) => return Left(s"invalid ut_metadata header: $e")
              case Right((header: BDict, consumed)) =>
                val msgType = header.getInt("msg_type").getOrElse(-1L)
                val piece = header.getInt("piece").getOrElse(-1L).toInt
                if msgType == 2 then return Left(s"peer rejected metadata piece $piece")
                else if msgType == 1 then
                  if piece < 0 || piece >= pieces.length then return Left(s"invalid metadata piece $piece")
                  else
                    val data = Arrays.copyOfRange(rest, consumed, rest.length)
                    val expectedSize =
                      if piece == pieces.length - 1 then metadataSize - piece * MetadataPieceSize
                      else MetadataPieceSize
                    if data.length != expectedSize then
                      return Left(s"unexpected metadata piece size ${data.length}, expected $expectedSize")
                    if pieces(piece) == null then
                      pieces(piece) = data
                      received += 1
                    if received == pieces.length then
                      val raw = assemble(pieces, metadataSize)
                      val digest = MessageDigest.getInstance("SHA-1").digest(raw)
                      if !Arrays.equals(digest, infohash) then return Left("metadata SHA1 does not match infohash")
                      return Right(FetchResult(raw, pexPeers.toVector))
              case Right(_) => return Left("ut_metadata header is not a dictionary")
    Left("metadata fetch ended without result")

  private def chunks(bytes: Array[Byte], size: Int): List[Array[Byte]] =
    val buf = List.newBuilder[Array[Byte]]
    var off = 0
    while off + size <= bytes.length do
      buf += Arrays.copyOfRange(bytes, off, off + size)
      off += size
    buf.result()

  private def assemble(pieces: Array[Array[Byte]], totalSize: Int): Array[Byte] =
    val raw = new Array[Byte](totalSize)
    var offset = 0
    pieces.foreach { p =>
      System.arraycopy(p, 0, raw, offset, p.length)
      offset += p.length
    }
    raw

  private def buildHandshake(infohash: Array[Byte]): Array[Byte] =
    val out = new Array[Byte](68)
    out(0) = 19
    System.arraycopy(ProtocolName, 0, out, 1, 19)
    out(25) = 0x10 // extension protocol bit (reserved[5])
    System.arraycopy(infohash, 0, out, 28, 20)
    System.arraycopy(randomPeerId(), 0, out, 48, 20)
    out

  private def randomPeerId(): Array[Byte] =
    val prefix = "-SD0100-".getBytes(StandardCharsets.US_ASCII)
    val out = new Array[Byte](20)
    System.arraycopy(prefix, 0, out, 0, prefix.length)
    val rnd = ThreadLocalRandom.current()
    var i = prefix.length
    while i < 20 do
      out(i) = ('0' + rnd.nextInt(10)).toByte
      i += 1
    out

  private def sendExtensionMessage(out: OutputStream, extId: Int, payload: Array[Byte]): Unit =
    val length = 2 + payload.length
    out.write(Array(((length >> 24) & 0xff).toByte, ((length >> 16) & 0xff).toByte, ((length >> 8) & 0xff).toByte, (length & 0xff).toByte))
    out.write(20)
    out.write(extId)
    out.write(payload)
    out.flush()
