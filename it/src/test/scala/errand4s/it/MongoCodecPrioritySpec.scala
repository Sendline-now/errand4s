package errand4s.it

import org.bson.{BsonDocument, BsonString, BsonValue}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import mongo4s.bson.BsonDocumentCodec
import mongo4s.bson.direct.WireCodec

import errand4s.Codec

import errand4s.mongo.MongoInstances.given

object MongoCodecPrioritySpec:
  final case class Both(value: String) derives WireCodec

  object Both:
    given BsonDocumentCodec[Both] = BsonDocumentCodec.make(
      value => new BsonDocument("viaDocument", new BsonString(value.value)),
      document => Right(Both(document.getString("viaDocument").getValue)),
    )

final class MongoCodecPrioritySpec extends AnyWordSpec, Matchers:
  import MongoCodecPrioritySpec.Both

  "MongoInstances" should {
    "prefer BsonDocumentCodec over WireCodec and BsonCodec for the same payload" in {
      val codec: Codec[Both, BsonValue] = summon
      val encoded                       = codec.encode(Both("letter"))
      encoded.isRight shouldBe true
      encoded.toOption.map(_.asDocument().getString("viaDocument").getValue) shouldBe Some("letter")
      codec.decode(encoded.toOption.get) shouldBe Right(Both("letter"))
    }
  }
