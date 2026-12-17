package errand4s.testkit

import errand4s.{Codec, CodecException}

object InMemoryInstances:
  given identityCodec: [A] => Codec[A, Any] = new Codec[A, Any]:
    def encode(value: A): Either[CodecException, Any]   = Right(value)
    def decode(encoded: Any): Either[CodecException, A] = Right(encoded.asInstanceOf[A])
