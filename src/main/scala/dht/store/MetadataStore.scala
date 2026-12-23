package dht.store

import dht.metadata.{TorrentFile, TorrentInfo}
import dht.node.NodeId

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet}
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*

final case class TorrentSummary(
    infohash: String,
    name: String,
    totalSize: Long,
    pieceLength: Long,
    fileCount: Int,
    isPrivate: Boolean,
    rawSize: Int,
    source: String,
    status: String,
    firstSeen: Long,
    lastSeen: Long
)

final case class TorrentDetail(summary: TorrentSummary, files: Vector[TorrentFile])

final case class StoreStats(
    total: Int,
    pending: Int,
    approved: Int,
    rejected: Int,
    totalSize: Long
)

object TorrentStatus:
  val Pending = "pending"
  val Approved = "approved"
  val Rejected = "rejected"
  val All: Set[String] = Set(Pending, Approved, Rejected)

/** SQLite-backed metadata store.
  *
  * The database lives at `<dataDir>/torrents.db`. Existing legacy
  * `index.jsonl` + `torrents/` data is imported on first start if the database
  * is empty.
  */
final class MetadataStore(dataDir: Path):
  Files.createDirectories(dataDir)
  Class.forName("org.sqlite.JDBC")

  private val dbPath: Path = dataDir.resolve("torrents.db").toAbsolutePath
  private val url: String = s"jdbc:sqlite:$dbPath"
  private val known = ConcurrentHashMap.newKeySet[String]()
  private val writeLock = new AnyRef

  initSchema()
  loadKnown()
  migrateLegacy()

  def contains(infohashHex: String): Boolean = known.contains(infohashHex)

  def knownInfohashes: java.util.Set[String] = known

  def count: Int = known.size()

  def save(infohash: Array[Byte], rawInfo: Array[Byte], info: TorrentInfo, source: String): Boolean =
    val hex = NodeId.toHex(infohash)
    if known.contains(hex) then false
    else
      writeLock.synchronized {
        if known.contains(hex) then false
        else
          val conn = connect()
          try
            conn.setAutoCommit(false)
            val now = System.currentTimeMillis()
            val ps = conn.prepareStatement(
              """INSERT INTO torrents
                |(infohash, name, total_size, piece_length, file_count, is_private,
                | raw_info, raw_size, source, status, first_seen, last_seen)
                |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
            )
            try
              ps.setString(1, hex)
              ps.setString(2, info.name)
              ps.setLong(3, info.totalSize)
              ps.setLong(4, info.pieceLength)
              ps.setInt(5, info.files.size)
              ps.setInt(6, if info.isPrivate then 1 else 0)
              ps.setBytes(7, rawInfo)
              ps.setInt(8, info.rawSize)
              ps.setString(9, source)
              ps.setString(10, TorrentStatus.Pending)
              ps.setLong(11, now)
              ps.setLong(12, now)
              val inserted = ps.executeUpdate()
              if inserted == 0 then
                conn.rollback()
                false
              else
                val fps = conn.prepareStatement(
                  "INSERT INTO files (infohash, idx, path, length) VALUES (?, ?, ?, ?)"
                )
                try
                  var idx = 0
                  info.files.foreach { f =>
                    fps.setString(1, hex)
                    fps.setInt(2, idx)
                    fps.setString(3, f.path)
                    fps.setLong(4, f.length)
                    fps.addBatch()
                    idx += 1
                  }
                  fps.executeBatch()
                finally fps.close()
                conn.commit()
                known.add(hex)
                true
            finally ps.close()
          catch
            case e: Exception =>
              try conn.rollback() catch case _: Exception => ()
              throw e
          finally conn.close()
      }

  def get(infohashHex: String): Option[TorrentDetail] =
    val hex = infohashHex.toLowerCase
    val conn = connect()
    try
      val ps = conn.prepareStatement(
        """SELECT infohash, name, total_size, piece_length, file_count, is_private,
          |       raw_size, source, status, first_seen, last_seen
          |FROM torrents WHERE infohash = ?""".stripMargin
      )
      try
        ps.setString(1, hex)
        val rs = ps.executeQuery()
        if !rs.next() then None
        else
          val summary = readSummary(rs)
          val fps = conn.prepareStatement("SELECT path, length FROM files WHERE infohash = ? ORDER BY idx")
          try
            fps.setString(1, hex)
            val frs = fps.executeQuery()
            val files = Vector.newBuilder[TorrentFile]
            while frs.next() do
              files += TorrentFile(frs.getString(1), frs.getLong(2))
            Some(TorrentDetail(summary, files.result()))
          finally fps.close()
      finally ps.close()
    finally conn.close()

  def search(
      query: String = "",
      limit: Int = 50,
      offset: Int = 0,
      status: Option[String] = None
  ): (Vector[TorrentSummary], Long) =
    val lim = limit.max(1).min(200)
    val off = offset.max(0)
    val q = query.trim.toLowerCase
    val statusFilter = status.map(_.trim.toLowerCase).filter(_.nonEmpty)
    val where = new StringBuilder("WHERE 1 = 1")
    val params = ArrayBuffer.empty[Any]
    if q.nonEmpty then
      val like = "%" + escapeLike(q) + "%"
      where.append(
        " AND (lower(t.name) LIKE ? ESCAPE '\\' OR EXISTS (SELECT 1 FROM files f WHERE f.infohash = t.infohash AND lower(f.path) LIKE ? ESCAPE '\\'))"
      )
      params += like
      params += like
    statusFilter.foreach { s =>
      where.append(" AND t.status = ?")
      params += s
    }

    val conn = connect()
    try
      val countSql = s"SELECT COUNT(*) FROM torrents t ${where.toString}"
      val cps = conn.prepareStatement(countSql)
      try
        bindParams(cps, params.toList)
        val crs = cps.executeQuery()
        val total = if crs.next() then crs.getLong(1) else 0L

        val sql =
          s"""SELECT t.infohash, t.name, t.total_size, t.piece_length, t.file_count, t.is_private,
             |       t.raw_size, t.source, t.status, t.first_seen, t.last_seen
             |FROM torrents t ${where.toString}
             |ORDER BY t.first_seen DESC LIMIT ? OFFSET ?""".stripMargin
        val ps = conn.prepareStatement(sql)
        try
          val bound = bindParams(ps, params.toList)
          ps.setInt(bound, lim)
          ps.setInt(bound + 1, off)
          val rs = ps.executeQuery()
          val rows = Vector.newBuilder[TorrentSummary]
          while rs.next() do rows += readSummary(rs)
          (rows.result(), total)
        finally ps.close()
      finally cps.close()
    finally conn.close()

  def updateStatus(infohashHex: String, status: String): Boolean =
    val normalized = status.trim.toLowerCase
    if !TorrentStatus.All.contains(normalized) then false
    else
      writeLock.synchronized {
        val conn = connect()
        try
          val ps = conn.prepareStatement("UPDATE torrents SET status = ? WHERE infohash = ?")
          try
            ps.setString(1, normalized)
            ps.setString(2, infohashHex.toLowerCase)
            ps.executeUpdate() > 0
          finally ps.close()
        finally conn.close()
      }

  def delete(infohashHex: String): Boolean =
    val hex = infohashHex.toLowerCase
    writeLock.synchronized {
      val conn = connect()
      try
        conn.setAutoCommit(false)
        val deleted =
          try
            val dps = conn.prepareStatement("DELETE FROM files WHERE infohash = ?")
            try
              dps.setString(1, hex)
              dps.executeUpdate()
            finally dps.close()
            val tps = conn.prepareStatement("DELETE FROM torrents WHERE infohash = ?")
            try
              tps.setString(1, hex)
              tps.executeUpdate() > 0
            finally tps.close()
          catch
            case e: Exception =>
              conn.rollback()
              throw e
        conn.commit()
        if deleted then known.remove(hex)
        deleted
      finally conn.close()
    }

  def stats: StoreStats =
    val conn = connect()
    try
      val ps = conn.prepareStatement(
        """SELECT COUNT(*),
          |       COALESCE(SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END), 0),
          |       COALESCE(SUM(CASE WHEN status = 'approved' THEN 1 ELSE 0 END), 0),
          |       COALESCE(SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END), 0),
          |       COALESCE(SUM(total_size), 0)
          |FROM torrents""".stripMargin
      )
      try
        val rs = ps.executeQuery()
        if rs.next() then
          StoreStats(
            total = rs.getInt(1),
            pending = rs.getInt(2),
            approved = rs.getInt(3),
            rejected = rs.getInt(4),
            totalSize = rs.getLong(5)
          )
        else StoreStats(0, 0, 0, 0, 0L)
      finally ps.close()
    finally conn.close()

  private def connect(): Connection =
    val c = DriverManager.getConnection(url)
    val st = c.createStatement()
    try
      st.execute("PRAGMA foreign_keys = ON")
      st.execute("PRAGMA busy_timeout = 5000")
    finally st.close()
    c

  private def initSchema(): Unit =
    val conn = connect()
    try
      val st = conn.createStatement()
      try
        st.execute("PRAGMA journal_mode = WAL")
        st.executeUpdate(
          """CREATE TABLE IF NOT EXISTS torrents (
            |  infohash TEXT PRIMARY KEY,
            |  name TEXT NOT NULL,
            |  total_size INTEGER NOT NULL,
            |  piece_length INTEGER NOT NULL,
            |  file_count INTEGER NOT NULL,
            |  is_private INTEGER NOT NULL DEFAULT 0,
            |  raw_info BLOB NOT NULL,
            |  raw_size INTEGER NOT NULL,
            |  source TEXT NOT NULL,
            |  status TEXT NOT NULL DEFAULT 'pending',
            |  first_seen INTEGER NOT NULL,
            |  last_seen INTEGER NOT NULL
            |)""".stripMargin
        )
        st.executeUpdate(
          """CREATE TABLE IF NOT EXISTS files (
            |  infohash TEXT NOT NULL,
            |  idx INTEGER NOT NULL,
            |  path TEXT NOT NULL,
            |  length INTEGER NOT NULL,
            |  PRIMARY KEY (infohash, idx),
            |  FOREIGN KEY (infohash) REFERENCES torrents(infohash) ON DELETE CASCADE
            |)""".stripMargin
        )
        st.executeUpdate("CREATE INDEX IF NOT EXISTS idx_torrents_name ON torrents(name)")
        st.executeUpdate("CREATE INDEX IF NOT EXISTS idx_torrents_first_seen ON torrents(first_seen)")
        st.executeUpdate("CREATE INDEX IF NOT EXISTS idx_torrents_status ON torrents(status)")
        st.executeUpdate("CREATE INDEX IF NOT EXISTS idx_files_path ON files(path)")
      finally st.close()
    finally conn.close()

  private def loadKnown(): Unit =
    val conn = connect()
    try
      val st = conn.createStatement()
      try
        val rs = st.executeQuery("SELECT infohash FROM torrents")
        while rs.next() do known.add(rs.getString(1))
      finally st.close()
    finally conn.close()

  private def migrateLegacy(): Unit =
    val indexFile = dataDir.resolve("index.jsonl")
    if known.isEmpty && Files.exists(indexFile) then
      val reader = Files.newBufferedReader(indexFile, StandardCharsets.UTF_8)
      try
        var line = reader.readLine()
        while line != null do
          extractInfohash(line).foreach { hex =>
            if !known.contains(hex) then
              val infoFile = dataDir.resolve("torrents").resolve(hex.substring(0, 2)).resolve(s"$hex.info")
              if Files.exists(infoFile) then
                try
                  val raw = Files.readAllBytes(infoFile)
                  TorrentInfo.parse(raw).foreach { info =>
                    NodeId.fromHex(hex).foreach(id => save(id.bytes, raw, info, "legacy"))
                  }
                catch case _: Exception => ()
          }
          line = reader.readLine()
      finally reader.close()

  private def extractInfohash(line: String): Option[String] =
    val marker = "\"infohash\":\""
    val start = line.indexOf(marker)
    if start < 0 then None
    else
      val from = start + marker.length
      val end = line.indexOf('"', from)
      if end > from then Some(line.substring(from, end).toLowerCase) else None

  private def readSummary(rs: ResultSet): TorrentSummary =
    TorrentSummary(
      infohash = rs.getString(1),
      name = rs.getString(2),
      totalSize = rs.getLong(3),
      pieceLength = rs.getLong(4),
      fileCount = rs.getInt(5),
      isPrivate = rs.getInt(6) != 0,
      rawSize = rs.getInt(7),
      source = rs.getString(8),
      status = rs.getString(9),
      firstSeen = rs.getLong(10),
      lastSeen = rs.getLong(11)
    )

  private def bindParams(ps: PreparedStatement, params: List[Any]): Int =
    var i = 1
    params.foreach { p =>
      p match
        case s: String => ps.setString(i, s)
        case n: Int    => ps.setInt(i, n)
        case n: Long   => ps.setLong(i, n)
        case _         => ps.setObject(i, null)
      i += 1
    }
    i

  private def escapeLike(value: String): String =
    value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
