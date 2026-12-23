import dht.bencode.*
import dht.metadata.{MetadataFetcher, TorrentInfo}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{DataInputStream, DataOutputStream}
import java.net.{ServerSocket, Socket}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.{Executors, TimeUnit}
import scala.util.Random

class MetadataFetcherTest extends AnyFlatSpec with Matchers:

  private def buildInfoDict(name: String, fileLength: Long): Array[Byte] =
    val info = BDict.of(
      "name" -> BBytes(name),
      "piece length" -> BInt(16384),
      "length" -> BInt(fileLength),
      "pieces" -> BBytes(new Array[Byte](20))
    )
    Bencode.encode(info)

  private def sha1(bytes: Array[Byte]): Array[Byte] =
    MessageDigest.getInstance("SHA-1").digest(bytes)

  /** Starts a fake seeder that speaks the BT handshake, BEP 10 extension
    * handshake and BEP 9 ut_metadata.
    */
  private def startFakeSeeder(
      infohash: Array[Byte],
      rawInfo: Array[Byte],
      advertiseMetadata: Boolean = true,
      pexPeers: List[(String, Int)] = Nil
  ): (ServerSocket, java.util.concurrent.ExecutorService) =
    val server = new ServerSocket(0)
    val pool = Executors.newSingleThreadExecutor()
    pool.submit(new Runnable {
      override def run(): Unit =
        try
          val client = server.accept()
          try
            val in = new DataInputStream(client.getInputStream)
            val out = new DataOutputStream(client.getOutputStream)
            val handshake = new Array[Byte](68)
            in.readFully(handshake)

            val reply = new Array[Byte](68)
            reply(0) = 19
            System.arraycopy("BitTorrent protocol".getBytes(StandardCharsets.US_ASCII), 0, reply, 1, 19)
            reply(25) = 0x10
            System.arraycopy(infohash, 0, reply, 28, 20)
            System.arraycopy("fake-seeder-00000001".getBytes(StandardCharsets.US_ASCII), 0, reply, 48, 20)
            out.write(reply)
            out.flush()

            // Read our extension handshake (ext id 0).
            val extLen = in.readInt()
            val extPayload = new Array[Byte](extLen)
            in.readFully(extPayload)
            if advertiseMetadata then
              val ext = BDict.of(
                "m" -> BDict.of("ut_metadata" -> BInt(7)),
                "metadata_size" -> BInt(rawInfo.length)
              )
              val payload = Bencode.encode(ext)
              out.writeInt(2 + payload.length)
              out.write(20)
              out.write(0)
              out.write(payload)
              out.flush()

              if pexPeers.nonEmpty then
                val added = pexPeers.flatMap { case (ip, port) =>
                  val parts = ip.split("\\.").map(_.toInt)
                  List(
                    parts(0).toByte,
                    parts(1).toByte,
                    parts(2).toByte,
                    parts(3).toByte,
                    ((port >> 8) & 0xff).toByte,
                    (port & 0xff).toByte
                  )
                }.toArray
                val pex = Bencode.encode(
                  BDict.of("added" -> BBytes(added), "added.f" -> BBytes(new Array[Byte](pexPeers.size)))
                )
                out.writeInt(2 + pex.length)
                out.write(20)
                out.write(2)
                out.write(pex)
                out.flush()

              val pieceCount = (rawInfo.length + 16383) / 16384
              var received = 0
              while received < pieceCount do
                val len = in.readInt()
                val msg = new Array[Byte](len)
                in.readFully(msg)
                val extId = msg(1) & 0xff
                if (msg(0) & 0xff) == 20 && extId == 7 then
                  val header = Bencode.decodePrefix(msg.drop(2)).toOption.get._1.asInstanceOf[BDict]
                  val piece = header.getInt("piece").getOrElse(0L).toInt
                  val start = piece * 16384
                  val end = math.min(start + 16384, rawInfo.length)
                  val data = rawInfo.slice(start, end)
                  val responseHeader = BDict.of(
                    "msg_type" -> BInt(1),
                    "piece" -> BInt(piece),
                    "total_size" -> BInt(rawInfo.length)
                  )
                  val headerBytes = Bencode.encode(responseHeader)
                  val total = 2 + headerBytes.length + data.length
                  out.writeInt(total)
                  out.write(20)
                  out.write(1)
                  out.write(headerBytes)
                  out.write(data)
                  out.flush()
                  received += 1
          finally client.close()
        catch case _: Exception => ()
    })
    (server, pool)

  "MetadataFetcher" should "fetch and verify metadata from a BEP9 peer" in {
    val rawInfo = buildInfoDict("test-torrent", 12345L)
    val infohash = sha1(rawInfo)
    val (server, pool) = startFakeSeeder(infohash, rawInfo)
    try
      val result = MetadataFetcher.fetch(
        new java.net.InetSocketAddress("127.0.0.1", server.getLocalPort),
        infohash,
        timeoutMs = 5000
      )
      result.toOption.map(_.toSeq) shouldBe Some(rawInfo.toSeq)
      TorrentInfo.parse(result.toOption.get).map(i => (i.name, i.totalSize)) shouldBe Right(("test-torrent", 12345L))
    finally
      server.close()
      pool.shutdownNow()
  }

  it should "reject metadata whose SHA1 does not match the infohash" in {
    val rawInfo = buildInfoDict("test-torrent", 12345L)
    val wrongHash = sha1("something-else".getBytes)
    val (server, pool) = startFakeSeeder(wrongHash, rawInfo)
    try
      val result = MetadataFetcher.fetch(
        new java.net.InetSocketAddress("127.0.0.1", server.getLocalPort),
        wrongHash,
        timeoutMs = 5000
      )
      result.left.toOption.get should include("SHA1")
    finally
      server.close()
      pool.shutdownNow()
  }

  it should "collect peers from BEP 11 PEX messages" in {
    val rawInfo = buildInfoDict("pex-torrent", 999L)
    val infohash = sha1(rawInfo)
    val (server, pool) = startFakeSeeder(
      infohash,
      rawInfo,
      pexPeers = List(("1.2.3.4", 6881), ("5.6.7.8", 6882))
    )
    try
      val result = MetadataFetcher.fetchWithPeers(
        new java.net.InetSocketAddress("127.0.0.1", server.getLocalPort),
        infohash,
        timeoutMs = 5000
      )
      result.map(r => (r.rawInfo.toSeq, r.pexPeers.map(_.key))) shouldBe
        Right((rawInfo.toSeq, Vector("1.2.3.4:6881", "5.6.7.8:6882")))
    finally
      server.close()
      pool.shutdownNow()
  }

  it should "parse multi-file torrents" in {
    val info = BDict.of(
      "name" -> BBytes("multi"),
      "piece length" -> BInt(32768),
      "files" -> BList(
        List(
          BDict.of("length" -> BInt(10), "path" -> BList(List(BBytes("a.txt")))),
          BDict.of("length" -> BInt(20), "path" -> BList(List(BBytes("dir"), BBytes("b.txt"))))
        )
      )
    )
    val parsed = TorrentInfo.parse(Bencode.encode(info))
    parsed.map(i => (i.totalSize, i.files.map(_.path))) shouldBe Right((30L, Vector("a.txt", "dir/b.txt")))
  }
