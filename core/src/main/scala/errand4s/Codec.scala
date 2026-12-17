package errand4s

final class CodecException(message: String, cause: Throwable = null) extends RuntimeException(message, cause)

trait Codec[A, Encoded]:
  def encode(value: A): Either[CodecException, Encoded]
  def decode(encoded: Encoded): Either[CodecException, A]

object Codec:
  def apply[A, Encoded](
      toEncoded: A => Either[CodecException, Encoded],
      fromEncoded: Encoded => Either[CodecException, A],
  ): Codec[A, Encoded] = new Codec[A, Encoded]:
    def encode(value: A): Either[CodecException, Encoded]   = toEncoded(value)
    def decode(encoded: Encoded): Either[CodecException, A] = fromEncoded(encoded)

  def id[A]: Codec[A, A] = new Codec[A, A]:
    def encode(value: A): Either[CodecException, A]   = Right(value)
    def decode(encoded: A): Either[CodecException, A] = Right(encoded)
