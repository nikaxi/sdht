package admin

import dht.pipeline.CrawlerStats
import dht.store.MetadataStore
import play.api.mvc.*
import play.api.mvc.Results.*
import play.api.routing.sird.*

final class AdminController(
    store: MetadataStore,
    statsProvider: () => CrawlerStats,
    actionBuilder: DefaultActionBuilder
):
  private val Action = actionBuilder

  def routes: PartialFunction[RequestHeader, Handler] =
    case GET(p"/admin")  => index
    case GET(p"/admin/") => index

  def index: Action[AnyContent] = Action { request =>
    val query = request.getQueryString("q").getOrElse("")
    val status = request.getQueryString("status").getOrElse("").trim.toLowerCase
    val limit = request.getQueryString("limit").flatMap(_.toIntOption).getOrElse(100)
    val offset = request.getQueryString("offset").flatMap(_.toIntOption).getOrElse(0)
    val html = AdminPage.render(store, statsProvider(), query, status, limit, offset)
    Ok(html).as("text/html; charset=utf-8")
  }
