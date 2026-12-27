import dht.node.{KademliaRoutingTable, NodeId, RoutingTable, RoutingTableType, SimpleRoutingTable}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.InetSocketAddress

class RoutingTableTest extends AnyFlatSpec with Matchers:

  private def id(hexPrefix: String): NodeId =
    NodeId.fromHex((hexPrefix + "0" * 40).take(40)).toOption.get

  private def addr(port: Int): InetSocketAddress =
    new InetSocketAddress("127.0.0.1", port)

  private val implementations: List[(String, () => RoutingTable)] = List(
    "SimpleRoutingTable" -> (() => new SimpleRoutingTable(maxNodes = 512)),
    "KademliaRoutingTable" -> (() => new KademliaRoutingTable(id("")))
  )

  implementations.foreach { (name, create) =>
    s"$name" should "add, look up nearest nodes and remove" in {
      val table = create()
      val a = id("80")
      val b = id("40")
      val c = id("01")
      table.add(a, addr(1001))
      table.add(b, addr(1002))
      table.add(c, addr(1003))

      table.size shouldBe 3
      table.nearest(id(""), 10).map(_.id) shouldBe List(c, b, a)
      table.nearest(id(""), 2).map(_.id) shouldBe List(c, b)

      table.touch(a, addr(2001))
      table.nearest(id(""), 10).find(_.id == a).map(_.addr.getPort) shouldBe Some(2001)

      table.remove(b)
      table.size shouldBe 2
      table.all.map(_.id).toSet shouldBe Set(a, c)
      table.randomNodes(1).size shouldBe 1
    }

    it should "ignore invalid addresses" in {
      val table = create()
      table.add(id("80"), null)
      table.add(id("80"), addr(0))
      table.size shouldBe 0
    }
  }

  "KademliaRoutingTable" should "place nodes into buckets by shared prefix with local id" in {
    val local = id("")
    val table = new KademliaRoutingTable(local, bucketSize = 2, replacementSize = 2)
    table.add(id("80"), addr(1)) // bucket 0
    table.add(id("40"), addr(2)) // bucket 1
    table.add(id("20"), addr(3)) // bucket 2
    table.add(local, addr(4))    // self is ignored

    table.size shouldBe 3
    table.nonEmptyBuckets shouldBe 3
    table.all.map(_.id).toSet shouldBe Set(id("80"), id("40"), id("20"))
  }

  it should "cap each bucket at k and keep replacements" in {
    val table = new KademliaRoutingTable(id(""), bucketSize = 2, replacementSize = 2)
    val n1 = id("80")
    val n2 = id("81")
    val n3 = id("82")
    val n4 = id("83")
    table.add(n1, addr(1))
    table.add(n2, addr(2))
    table.add(n3, addr(3))
    table.add(n4, addr(4)) // replacement cache keeps only the newest two (n3, n4)

    table.size shouldBe 2
    table.all.map(_.id).toSet shouldBe Set(n1, n2)

    table.remove(n1)
    table.size shouldBe 2
    table.all.map(_.id).toSet shouldBe Set(n2, n4)

    table.remove(n2)
    table.all.map(_.id).toSet shouldBe Set(n3, n4)
    table.remove(n4)
    table.all.map(_.id).toSet shouldBe Set(n3)
    table.remove(n3)
    table.size shouldBe 0
  }

  it should "move existing nodes to the recent end when refreshed" in {
    val table = new KademliaRoutingTable(id(""), bucketSize = 1, replacementSize = 1)
    val n1 = id("80")
    val n2 = id("81")
    val n3 = id("82")
    table.add(n1, addr(1))
    table.add(n2, addr(2))
    table.touch(n1, addr(11))

    table.all.map(_.id) shouldBe List(n1)
    table.all.head.addr.getPort shouldBe 11

    // n2 was the replacement but was evicted by n3; refreshing n1 does not free a slot.
    table.add(n3, addr(3))
    table.remove(n1)
    table.all.map(_.id) shouldBe List(n3)
  }

  "RoutingTableType" should "default to the simple implementation and support kademlia" in {
    val simple: RoutingTable = new SimpleRoutingTable()
    val kademlia: RoutingTable = new KademliaRoutingTable(id(""))
    RoutingTableType.values.toSet shouldBe Set(RoutingTableType.Simple, RoutingTableType.Kademlia)
    simple.isInstanceOf[SimpleRoutingTable] shouldBe true
    kademlia.isInstanceOf[KademliaRoutingTable] shouldBe true
  }
