package dht.http

object Json:
  def escape(s: String): String =
    val sb = new StringBuilder(s.length + 8)
    var i = 0
    while i < s.length do
      s.charAt(i) match
        case '"'  => sb.append("\\\"")
        case '\\' => sb.append("\\\\")
        case '\n' => sb.append("\\n")
        case '\r' => sb.append("\\r")
        case '\t' => sb.append("\\t")
        case c if c < 0x20 => sb.append(f"\\u${c.toInt}%04x")
        case c    => sb.append(c)
      i += 1
    sb.toString

  def str(s: String): String = "\"" + escape(s) + "\""

  def num(n: Long): String = n.toString

  def bool(b: Boolean): String = b.toString

  def arr(items: Seq[String]): String = items.mkString("[", ",", "]")

  def obj(fields: (String, String)*): String =
    fields.map { case (k, v) => str(k) + ":" + v }.mkString("{", ",", "}")

  def optStr(value: Option[String]): String = value.map(str).getOrElse("null")
