package front

import dht.store.{MetadataStore, TorrentStatus}
import play.api.mvc.*
import play.api.mvc.Results.*
import play.api.routing.sird.*

/** Public front site. Every route restricts data to approved torrents. */
final class FrontController(
    store: MetadataStore,
    actionBuilder: DefaultActionBuilder
):
  private val Action = actionBuilder

  def routes: PartialFunction[RequestHeader, Handler] =
    case GET(p"/")            => index
    case GET(p"/torrent/$hex") => detail(hex)

  def index: Action[AnyContent] = Action { request =>
    val query = request.getQueryString("q").getOrElse("")
    val limit = request.getQueryString("limit").flatMap(_.toIntOption).getOrElse(20)
    val offset = request.getQueryString("offset").flatMap(_.toIntOption).getOrElse(0)
    Ok(FrontPage.renderIndex(store, query, limit, offset)).as("text/html; charset=utf-8")
  }

  def detail(hex: String): Action[AnyContent] = Action { _ =>
    store.get(hex).filter(_.summary.status == TorrentStatus.Approved) match
      case Some(d) =>
        Ok(FrontPage.renderDetail(d)).as("text/html; charset=utf-8")
      case None =>
        NotFound(FrontPage.renderNotFound(hex)).as("text/html; charset=utf-8")
  }
