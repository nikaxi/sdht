import dht.pipeline.{CidrRange, PeerFilter}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PeerFilterTest extends AnyFlatSpec with Matchers:

  "CidrRange" should "parse exact IPs, prefixes and CIDR ranges" in {
    val exact = CidrRange.parse("8.8.8.8").get
    exact.contains(java.net.InetAddress.getByName("8.8.8.8").getAddress) shouldBe true
    exact.contains(java.net.InetAddress.getByName("8.8.8.9").getAddress) shouldBe false

    val prefix = CidrRange.parse("192.168.").get
    prefix.contains(java.net.InetAddress.getByName("192.168.1.5").getAddress) shouldBe true
    prefix.contains(java.net.InetAddress.getByName("192.169.1.5").getAddress) shouldBe false

    val cidr = CidrRange.parse("10.0.0.0/8").get
    cidr.contains(java.net.InetAddress.getByName("10.1.2.3").getAddress) shouldBe true
    cidr.contains(java.net.InetAddress.getByName("11.0.0.1").getAddress) shouldBe false

    CidrRange.parse("# comment") shouldBe None
    CidrRange.parse("") shouldBe None
    CidrRange.parse("not-an-ip") shouldBe None
  }

  "PeerFilter" should "filter private addresses and apply blocklist" in {
    val blocked = List(CidrRange.parse("203.0.113.0/24").get, CidrRange.parse("198.51.100.7").get)
    val filter = new PeerFilter(filterPrivate = true, blocked)
    filter.allow("127.0.0.1") shouldBe false
    filter.allow("192.168.1.10") shouldBe false
    filter.allow("10.0.0.1") shouldBe false
    filter.allow("8.8.8.8") shouldBe true
    filter.allow("203.0.113.9") shouldBe false
    filter.allow("198.51.100.7") shouldBe false

    val allowPrivate = new PeerFilter(filterPrivate = false, blocked = Nil)
    allowPrivate.allow("127.0.0.1") shouldBe true
  }
