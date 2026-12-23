package dht.metadata

import dht.bencode.*

final case class TorrentFile(path: String, length: Long)

final case class TorrentInfo(
    name: String,
    pieceLength: Long,
    totalSize: Long,
    files: Vector[TorrentFile],
    isPrivate: Boolean,
    rawSize: Int
)

object TorrentInfo:
  def parse(raw: Array[Byte]): Either[String, TorrentInfo] =
    Bencode.decode(raw).flatMap {
      case d: BDict => fromDict(d, raw.length)
      case _        => Left("info dict is not a bencoded dictionary")
    }

  private def fromDict(d: BDict, rawSize: Int): Either[String, TorrentInfo] =
    val name = d.getString("name").getOrElse("")
    if name.isEmpty then return Left("info dict missing name")
    val pieceLength = d.getInt("piece length").getOrElse(0L)
    if pieceLength <= 0 then return Left("info dict missing/invalid piece length")
    val isPrivate = d.getInt("private").contains(1L)

    d.getInt("length") match
      case Some(len) =>
        if len < 0 then Left("negative file length")
        else Right(TorrentInfo(name, pieceLength, len, Vector(TorrentFile(name, len)), isPrivate, rawSize))
      case None =>
        d.getList("files") match
          case None => Left("info dict has neither length nor files")
          case Some(list) =>
            val files = Vector.newBuilder[TorrentFile]
            var total = 0L
            var error: Option[String] = None
            val it = list.iterator
            while it.hasNext && error.isEmpty do
              it.next() match
                case fd: BDict =>
                  val len = fd.getInt("length").getOrElse(-1L)
                  if len < 0 then error = Some("invalid file length in files list")
                  else
                    val pathParts = fd.getList("path").map { parts =>
                      parts.collect { case BBytes(b) => new String(b, java.nio.charset.StandardCharsets.UTF_8) }
                    }.getOrElse(Nil)
                    if pathParts.isEmpty then error = Some("file entry missing path")
                    else
                      files += TorrentFile(pathParts.mkString("/"), len)
                      total += len
                case _ => error = Some("files list entry is not a dictionary")
            error match
              case Some(e) => Left(e)
              case None    => Right(TorrentInfo(name, pieceLength, total, files.result(), isPrivate, rawSize))
