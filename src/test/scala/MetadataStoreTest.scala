import dht.bencode.*
import dht.metadata.TorrentInfo
import dht.store.MetadataStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.security.MessageDigest

class MetadataStoreTest extends AnyFlatSpec with Matchers:

  private def sampleRaw(name: String, length: Long): Array[Byte] =
    Bencode.encode(
      BDict.of(
        "name" -> BBytes(name),
        "piece length" -> BInt(16384),
        "length" -> BInt(length),
        "pieces" -> BBytes(new Array[Byte](20))
      )
    )

  private def multiFileRaw(name: String): Array[Byte] =
    Bencode.encode(
      BDict.of(
        "name" -> BBytes(name),
        "piece length" -> BInt(16384),
        "files" -> BList(
          List(
            BDict.of("length" -> BInt(10), "path" -> BList(List(BBytes("docs"), BBytes("readme.txt")))),
            BDict.of("length" -> BInt(20), "path" -> BList(List(BBytes("video.mp4"))))
          )
        )
      )
    )

  private def sha1(bytes: Array[Byte]): Array[Byte] =
    MessageDigest.getInstance("SHA-1").digest(bytes)

  "MetadataStore" should "save, query, update, delete and persist" in {
    val dir = Files.createTempDirectory("dht-store-test")
    val raw = multiFileRaw("alpha-torrent")
    val info = TorrentInfo.parse(raw).toOption.get
    val ih = sha1(raw)
    val hex = dht.node.NodeId.toHex(ih)

    val store = new MetadataStore(dir)
    store.count shouldBe 0
    store.contains(hex) shouldBe false

    store.save(ih, raw, info, "test") shouldBe true
    store.save(ih, raw, info, "test") shouldBe false
    store.count shouldBe 1
    store.contains(hex) shouldBe true

    val detail = store.get(hex).get
    detail.summary.name shouldBe "alpha-torrent"
    detail.summary.totalSize shouldBe 30L
    detail.summary.status shouldBe "pending"
    detail.files.map(_.path) shouldBe Vector("docs/readme.txt", "video.mp4")

    val (byName, total1) = store.search("alpha", 10, 0, None)
    total1 shouldBe 1L
    byName.head.infohash shouldBe hex

    val (byFile, total2) = store.search("readme", 10, 0, None)
    total2 shouldBe 1L
    byFile.size shouldBe 1

    store.updateStatus(hex, "approved") shouldBe true
    store.updateStatus(hex, "bogus") shouldBe false
    store.stats.approved shouldBe 1
    store.stats.pending shouldBe 0

    val reopened = new MetadataStore(dir)
    reopened.contains(hex) shouldBe true
    reopened.get(hex).get.summary.status shouldBe "approved"

    reopened.delete(hex) shouldBe true
    reopened.count shouldBe 0
    reopened.get(hex) shouldBe None
    reopened.search("alpha", 10, 0, None)._2 shouldBe 0L
  }

  it should "treat LIKE wildcards in search queries literally" in {
    val dir = Files.createTempDirectory("dht-store-test")
    val store = new MetadataStore(dir)
    val raw = sampleRaw("100%_match", 100L)
    val info = TorrentInfo.parse(raw).toOption.get
    store.save(sha1(raw), raw, info, "test") shouldBe true

    store.search("%", 10, 0, None)._2 shouldBe 1L
    store.search("_match", 10, 0, None)._2 shouldBe 1L
    store.search("100%", 10, 0, None)._2 shouldBe 1L
  }
