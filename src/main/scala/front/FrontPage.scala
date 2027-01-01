package front

import dht.store.{MetadataStore, TorrentDetail, TorrentStatus, TorrentSummary}

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneId}

/** Server-side rendered public front site. Only approved torrents are exposed. */
object FrontPage:
  private val timeFormatter: DateTimeFormatter =
    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault())

  def renderIndex(
      store: MetadataStore,
      query: String,
      limit: Int,
      offset: Int
  ): String =
    val safeLimit = limit.max(1).min(100)
    val safeOffset = offset.max(0)
    val (rows: Vector[TorrentSummary], total: Long) =
      store.search(query, safeLimit, safeOffset, Some(TorrentStatus.Approved))
    _root_.views.html.front.index(rows, total, query, safeLimit, safeOffset).body

  def renderDetail(detail: TorrentDetail): String =
    _root_.views.html.front.detail(detail).body

  def renderNotFound(infohash: String): String =
    _root_.views.html.front.notFound(infohash).body

  def formatSize(n: Long): String =
    if n >= 1073741824L then f"${n / 1073741824.0}%.2f GB"
    else if n >= 1048576L then f"${n / 1048576.0}%.2f MB"
    else if n >= 1024L then f"${n / 1024.0}%.2f KB"
    else s"$n B"

  def formatTime(epochMillis: Long): String =
    timeFormatter.format(Instant.ofEpochMilli(epochMillis))

  def pageUrl(query: String, limit: Int, offset: Int): String =
    val params = Seq(
      "q" -> query,
      "limit" -> limit.toString,
      "offset" -> offset.toString
    ).filter(_._2.nonEmpty).map { case (key, value) =>
      key + "=" + URLEncoder.encode(value, StandardCharsets.UTF_8)
    }
    if params.isEmpty then "/" else "/?" + params.mkString("&")
