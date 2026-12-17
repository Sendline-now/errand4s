package errand4s.runtime.kyo

import kyo.{AllowUnsafe, Async, Duration, KyoApp, Sync}

import errand4s.Effect
import errand4s.testkit.RunnerBehaviour

import errand4s.runtime.kyo.KyoInstances.given

final class KyoRunnerSpec extends RunnerBehaviour[KIO]("Kyo"):
  private given AllowUnsafe = AllowUnsafe.embrace.danger

  def run[A](fa: KIO[A]): A   = Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.Infinity)(fa))
  def never: KIO[Unit]        = Async.never
  def cancelItself: KIO[Unit] = summon[Effect[KIO]].raiseError(InterruptedException("cancelled"))
