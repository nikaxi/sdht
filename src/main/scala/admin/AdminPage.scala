package admin

import dht.pipeline.CrawlerStats
import dht.store.{MetadataStore, StoreStats, TorrentSummary}

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneId}

/** Server-side rendered admin page backed by Play Twirl templates. */
object AdminPage:
  private val timeFormatter: DateTimeFormatter =
    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault())

  def render(
      store: MetadataStore,
      crawler: CrawlerStats,
      query: String,
      statusFilter: String,
      limit: Int,
      offset: Int
  ): String =
    val storeStats: StoreStats = store.stats
    val safeLimit = limit.max(1).min(200)
    val safeOffset = offset.max(0)
    val (rows: Vector[TorrentSummary], total: Long) =
      store.search(query, safeLimit, safeOffset, Option(statusFilter).map(_.trim).filter(_.nonEmpty))
    _root_.views.html.admin(
      crawler,
      storeStats,
      rows,
      total,
      query,
      statusFilter,
      safeLimit,
      safeOffset
    ).body

  def formatSize(n: Long): String =
    if n >= 1073741824L then f"${n / 1073741824.0}%.2f GB"
    else if n >= 1048576L then f"${n / 1048576.0}%.2f MB"
    else if n >= 1024L then f"${n / 1024.0}%.2f KB"
    else s"$n B"

  def formatTime(epochMillis: Long): String =
    timeFormatter.format(Instant.ofEpochMilli(epochMillis))

  def pageUrl(query: String, statusFilter: String, limit: Int, offset: Int): String =
    val params = Seq(
      "q" -> query,
      "status" -> statusFilter,
      "limit" -> limit.toString,
      "offset" -> offset.toString
    ).filter(_._2.nonEmpty).map { case (key, value) =>
      key + "=" + URLEncoder.encode(value, StandardCharsets.UTF_8)
    }
    if params.isEmpty then "/admin" else "/admin?" + params.mkString("&")
