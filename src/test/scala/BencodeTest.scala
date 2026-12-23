import dht.bencode.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets

class BencodeTest extends AnyFlatSpec with Matchers:

  "Bencode" should "round-trip integers, strings, lists and dicts" in {
    val value = BDict.of(
      "int" -> BInt(42),
      "neg" -> BInt(-7),
      "str" -> BBytes("hello"),
      "list" -> BList(List(BInt(1), BBytes("a"), BList(Nil))),
      "nested" -> BDict.of("k" -> BBytes("v"))
    )
    val encoded = Bencode.encode(value)
    Bencode.decode(encoded) shouldBe Right(value)
  }

  it should "encode dictionary keys in canonical byte order" in {
    val encoded = Bencode.encode(BDict.of("b" -> BInt(1), "a" -> BInt(2)))
    new String(encoded, StandardCharsets.US_ASCII) shouldBe "d1:ai2e1:bi1ee"
  }

  it should "parse a prefix and report consumed bytes" in {
    val raw = "d8:msg_typei1e5:piecei0e10:total_sizei10eeRAW".getBytes(StandardCharsets.US_ASCII)
    val Right((header: BDict, consumed)) = Bencode.decodePrefix(raw): @unchecked
    header.getInt("msg_type") shouldBe Some(1)
    header.getInt("piece") shouldBe Some(0)
    new String(raw.drop(consumed), StandardCharsets.US_ASCII) shouldBe "RAW"
  }

  it should "reject malformed input" in {
    Bencode.decode("i03e".getBytes).isLeft shouldBe true
    Bencode.decode("i-0e".getBytes).isLeft shouldBe true
    Bencode.decode("3:ab".getBytes).isLeft shouldBe true
    Bencode.decode("lejunk".getBytes).isLeft shouldBe true
    Bencode.decode("d1:ae".getBytes).isLeft shouldBe true
    Bencode.decode("".getBytes).isLeft shouldBe true
  }

  it should "reject excessive nesting" in {
    val deep = ("l" * 100 + "e" * 100).getBytes
    Bencode.decode(deep).isLeft shouldBe true
  }
