package admin

import dht.pipeline.CrawlerStats
import dht.store.{MetadataStore, TorrentDetail, TorrentStatus, TorrentSummary}
import play.api.libs.json.*
import play.api.mvc.*
import play.api.mvc.Results.*
import play.api.routing.sird.*

/** JSON API kept compatible with the previous custom HttpServer implementation. */
final class TorrentApiController(
    store: MetadataStore,
    statsProvider: () => CrawlerStats,
    actionBuilder: DefaultActionBuilder
):
  private val Action = actionBuilder

  private val corsHeaders = Seq(
    "Access-Control-Allow-Origin" -> "*",
    "Access-Control-Allow-Methods" -> "GET,POST,DELETE,OPTIONS",
    "Access-Control-Allow-Headers" -> "Content-Type"
  )

  private def withCors(result: Result): Result = result.withHeaders(corsHeaders*)

  def routes: PartialFunction[RequestHeader, Handler] =
    case GET(p"/api/health") =>
      Action { withCors(Ok(Json.obj("status" -> "ok"))) }
    case GET(p"/api/stats") =>
      stats
    case GET(p"/api/torrents") =>
      list
    case GET(p"/api/torrents/$hex") =>
      detail(hex)
    case DELETE(p"/api/torrents/$hex") =>
      delete(hex)
    case POST(p"/api/torrents/$hex/$subpath") if subpath == "status" || subpath == "review" =>
      updateStatus(hex)

  def fallback: PartialFunction[RequestHeader, Handler] =
    case req if req.method == "OPTIONS" =>
      Action { withCors(NoContent) }
    case _ =>
      Action { withCors(NotFound(Json.obj("error" -> "not found"))) }

  private def stats: Action[AnyContent] = Action { _ =>
    val cs = statsProvider()
    val ss = store.stats
    val crawlerJson = Json.obj(
      "running" -> cs.running,
      "discovered" -> cs.discovered,
      "peers" -> cs.peers,
      "fetched" -> cs.fetched,
      "failed" -> cs.failed,
      "skippedPrivate" -> cs.skippedPrivate,
      "pending" -> cs.pending,
      "queue" -> cs.queue,
      "dhtNodes" -> cs.dhtNodes,
      "udpPort" -> cs.udpPort
    )
    val storeJson = Json.obj(
      "total" -> ss.total,
      "pending" -> ss.pending,
      "approved" -> ss.approved,
      "rejected" -> ss.rejected,
      "totalSize" -> ss.totalSize,
      "known" -> cs.known
    )
    withCors(Ok(Json.obj("crawler" -> crawlerJson, "store" -> storeJson)))
  }

  private def list: Action[AnyContent] = Action { request =>
    val q = request.getQueryString("q").getOrElse("")
    val limit = request.getQueryString("limit").flatMap(_.toIntOption).getOrElse(50)
    val offset = request.getQueryString("offset").flatMap(_.toIntOption).getOrElse(0)
    val status = request.getQueryString("status").filter(_.nonEmpty)
    val (rows, total) = store.search(q, limit, offset, status)
    withCors(
      Ok(
        Json.obj(
          "total" -> total,
          "limit" -> limit.max(1).min(200),
          "offset" -> offset.max(0),
          "items" -> Json.arr(rows.map(summaryJson)*)
        )
      )
    )
  }

  private def detail(hex: String): Action[AnyContent] = Action { _ =>
    store.get(hex) match
      case Some(d) => withCors(Ok(detailJson(d)))
      case None    => withCors(NotFound(Json.obj("error" -> "torrent not found")))
  }

  private def delete(hex: String): Action[AnyContent] = Action { _ =>
    if store.delete(hex) then withCors(Ok(Json.obj("deleted" -> true)))
    else withCors(NotFound(Json.obj("error" -> "torrent not found")))
  }

  private def updateStatus(hex: String): Action[AnyContent] = Action { request =>
    val status = request
      .getQueryString("status")
      .orElse(extractStatus(request))
      .map(_.trim.toLowerCase)
      .getOrElse("")
    if !TorrentStatus.All.contains(status) then
      withCors(BadRequest(Json.obj("error" -> "invalid status, expected pending/approved/rejected")))
    else if store.updateStatus(hex, status) then
      withCors(Ok(Json.obj("updated" -> true, "status" -> status)))
    else withCors(NotFound(Json.obj("error" -> "torrent not found")))
  }

  private def extractStatus(request: Request[AnyContent]): Option[String] =
    request.body.asJson
      .flatMap(js => (js \ "status").asOpt[String])
      .orElse(
        request.body.asFormUrlEncoded
          .flatMap(_.get("status").flatMap(_.headOption))
      )
      .orElse(request.body.asText.filter(_.trim.nonEmpty))
      .map(_.trim)

  private def summaryJson(s: TorrentSummary): JsObject =
    Json.obj(
      "infohash" -> s.infohash,
      "name" -> s.name,
      "totalSize" -> s.totalSize,
      "pieceLength" -> s.pieceLength,
      "fileCount" -> s.fileCount,
      "isPrivate" -> s.isPrivate,
      "rawSize" -> s.rawSize,
      "source" -> s.source,
      "status" -> s.status,
      "firstSeen" -> s.firstSeen,
      "lastSeen" -> s.lastSeen
    )

  private def detailJson(d: TorrentDetail): JsObject =
    val filesJson = Json.arr(
      d.files.map(f => Json.obj("path" -> f.path, "length" -> f.length))*
    )
    summaryJson(d.summary) + ("files" -> filesJson)
