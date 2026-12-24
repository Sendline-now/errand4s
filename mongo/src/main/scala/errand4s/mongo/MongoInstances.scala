package errand4s.mongo

import scala.util.control.NonFatal

import org.bson.BsonValue

import mongo4s.bson.{BsonCodec, BsonDocumentCodec}
import mongo4s.bson.direct.WireCodec
import errand4s.{Codec, CodecException}

trait MongoLowPriorityInstances:
  given bsonCodec: [A] => (codec: BsonCodec[A]) => Codec[A, BsonValue] = MongoInstances.fromBsonCodec(codec)

trait MongoMediumPriorityInstances extends MongoLowPriorityInstances:
  given wireCodec: [A] => (codec: WireCodec[A]) => Codec[A, BsonValue] = MongoInstances.fromBsonCodec(codec.toBsonCodec)

trait MongoInstances extends MongoMediumPriorityInstances:
  given unitCodec: Codec[Unit, BsonValue] = new Codec[Unit, BsonValue]:
    def encode(value: Unit): Either[CodecException, BsonValue]   = Right(new org.bson.BsonDocument())
    def decode(encoded: BsonValue): Either[CodecException, Unit] = Right(())

  given bsonDocumentCodec: [A] => (codec: BsonDocumentCodec[A]) => Codec[A, BsonValue] = new Codec[A, BsonValue]:
    def encode(value: A): Either[CodecException, BsonValue] =
      try Right(codec.encodeDocument(value))
      catch case NonFatal(error) => Left(CodecException(s"cannot encode ${value.getClass.getName}: ${error.getMessage}", error))

    def decode(encoded: BsonValue): Either[CodecException, A] =
      if !encoded.isDocument then Left(CodecException("the stored payload is not a BSON document"))
      else codec.decodeDocument(encoded.asDocument()).left.map(error => CodecException(error.toString))

object MongoInstances extends MongoInstances:
  private[mongo] def fromBsonCodec[A](codec: BsonCodec[A]): Codec[A, BsonValue] = new Codec[A, BsonValue]:
    def encode(value: A): Either[CodecException, BsonValue] =
      try Right(codec.encode(value))
      catch case NonFatal(error) => Left(CodecException(s"cannot encode ${value.getClass.getName}: ${error.getMessage}", error))

    def decode(encoded: BsonValue): Either[CodecException, A] =
      codec.decode(encoded).left.map(error => CodecException(error.toString))
