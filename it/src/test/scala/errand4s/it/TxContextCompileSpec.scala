package errand4s.it

import scala.compiletime.testing.typeCheckErrors

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

final class TxContextCompileSpec extends AnyWordSpec, Matchers:
  "TxContext" should {
    "refuse to silently auto-commit in a helper generic over Tx" in {
      val errors = typeCheckErrors(
        """
        import cats.effect.IO
        import com.mongodb.reactivestreams.client.ClientSession
        import errand4s.*
        def helper[Tx](errands: Errands[IO, Tx], errand: Errand[Int], session: Option[ClientSession])(using
            Effect[IO],
            Codec[Int, errands.Encoded],
        ) =
          given Option[ClientSession] = session
          errands.enqueue(errand(1))
        """
      )
      errors should not be empty
    }

    "refuse to auto-commit even for a concrete ClientSession helper" in {
      val errors = typeCheckErrors(
        """
        import cats.effect.IO
        import com.mongodb.reactivestreams.client.ClientSession
        import errand4s.*
        def helper(errands: Errands[IO, ClientSession], errand: Errand[Int])(using
            Effect[IO],
            Codec[Int, errands.Encoded],
        ) =
          errands.enqueue(errand(1))
        """
      )
      errors should not be empty
    }

    "accept explicit auto-commit and an in-scope session" in {
      val errors = typeCheckErrors(
        """
        import cats.effect.IO
        import com.mongodb.reactivestreams.client.ClientSession
        import errand4s.*
        def outside(errands: Errands[IO, ClientSession], errand: Errand[Int])(using
            Effect[IO],
            Codec[Int, errands.Encoded],
        ) =
          errands.enqueueAuto(errand(1))
        def inside(errands: Errands[IO, ClientSession], errand: Errand[Int], session: Option[ClientSession])(using
            Effect[IO],
            Codec[Int, errands.Encoded],
        ) =
          given Option[ClientSession] = session
          errands.enqueue(errand(1))
        """
      )
      errors shouldBe empty
    }
  }
