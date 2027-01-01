import dht.bencode.*
import admin.ApiServer
import dht.metadata.TorrentInfo
import dht.pipeline.CrawlerStats
import dht.store.MetadataStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.Files
import java.security.MessageDigest

class ApiServerTest extends AnyFlatSpec with Matchers:

  private val dummyStats = CrawlerStats(
    discovered = 1,
    peers = 2,
    fetched = 3,
    failed = 0,
    skippedPrivate = 0,
    known = 1,
    pending = 0,
    queue = 0,
    dhtNodes = 4,
    udpPort = 6881,
    running = true
  )

  "ApiServer" should "serve health, search, detail, status and delete endpoints" in {
    val dir = Files.createTempDirectory("dht-api-test")
    val store = new MetadataStore(dir)
    val raw = Bencode.encode(
      BDict.of(
        "name" -> BBytes("api-test-torrent"),
        "piece length" -> BInt(16384),
        "length" -> BInt(1234),
        "pieces" -> BBytes(new Array[Byte](20))
      )
    )
    val info = TorrentInfo.parse(raw).toOption.get
    val ih = MessageDigest.getInstance("SHA-1").digest(raw)
    val hex = dht.node.NodeId.toHex(ih)
    store.save(ih, raw, info, "test") shouldBe true

    val api = new ApiServer(0, store, () => dummyStats, "127.0.0.1")
    api.start()
    val client = HttpClient.newHttpClient()
    def get(path: String): HttpResponse[String] =
      client.send(HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:${api.localPort}$path")).GET().build(), HttpResponse.BodyHandlers.ofString())
    def post(path: String): HttpResponse[String] =
      client.send(HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:${api.localPort}$path")).POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString())
    def delete(path: String): HttpResponse[String] =
      client.send(HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:${api.localPort}$path")).DELETE().build(), HttpResponse.BodyHandlers.ofString())

    try
      val front = get("/")
      front.statusCode() shouldBe 200
      front.headers().firstValue("Content-Type").orElse("") should include("text/html")
      front.body() should include("公开种子索引")
      front.body() should not include "api-test-torrent"

      val hiddenDetail = get(s"/torrent/$hex")
      hiddenDetail.statusCode() shouldBe 404

      val admin = get("/admin")
      admin.statusCode() shouldBe 200
      admin.headers().firstValue("Content-Type").orElse("") should include("text/html")
      admin.body() should include("scala-dht 管理后台")
      admin.body() should include("api-test-torrent")

      val health = get("/api/health")
      health.statusCode() shouldBe 200
      health.body() should include("ok")

      val stats = get("/api/stats")
      stats.statusCode() shouldBe 200
      stats.body() should include("\"total\":1")

      val list = get("/api/torrents?q=api-test")
      list.statusCode() shouldBe 200
      list.body() should include(hex)
      list.body() should include("\"total\":1")

      val detail = get(s"/api/torrents/$hex")
      detail.statusCode() shouldBe 200
      detail.body() should include("\"files\"")

      val status = post(s"/api/torrents/$hex/status?status=approved")
      status.statusCode() shouldBe 200
      status.body() should include("approved")
      store.get(hex).get.summary.status shouldBe "approved"

      val approvedFront = get("/")
      approvedFront.statusCode() shouldBe 200
      approvedFront.body() should include("api-test-torrent")

      val approvedDetail = get(s"/torrent/$hex")
      approvedDetail.statusCode() shouldBe 200
      approvedDetail.body() should include("api-test-torrent")

      val badStatus = post(s"/api/torrents/$hex/status?status=nope")
      badStatus.statusCode() shouldBe 400

      val deleted = delete(s"/api/torrents/$hex")
      deleted.statusCode() shouldBe 200
      store.get(hex) shouldBe None

      val missing = get(s"/api/torrents/$hex")
      missing.statusCode() shouldBe 404
    finally api.stop()
  }
