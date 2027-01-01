package admin

import dht.pipeline.CrawlerStats
import dht.store.MetadataStore
import play.api.Mode
import play.api.mvc.{Handler, RequestHeader}
import play.api.routing.sird.*
import play.core.server.{NettyServer, Server, ServerConfig}

/** Embedded Play Framework HTTP server serving the admin UI, front site and JSON API. */
final class ApiServer(
    port: Int,
    store: MetadataStore,
    statsProvider: () => CrawlerStats,
    host: String = "127.0.0.1"
):
  private var server: Server = null
  @volatile private var boundPort: Int = -1

  def localPort: Int = boundPort

  def start(): Unit =
    val serverConfig = ServerConfig(
      port = Some(port),
      address = host,
      mode = Mode.Prod
    )
    server = NettyServer.fromRouterWithComponents(serverConfig) { components =>
      val action = components.defaultActionBuilder
      val adminController = new AdminController(store, statsProvider, action)
      val apiController = new TorrentApiController(store, statsProvider, action)
      val frontController = new front.FrontController(store, action)
      adminController.routes
        .orElse(frontController.routes)
        .orElse(apiController.routes)
        .orElse(apiController.fallback)
    }
    boundPort = server.mainAddress.getPort

  def stop(): Unit =
    if server != null then
      try server.stop() catch case _: Exception => ()
      server = null
