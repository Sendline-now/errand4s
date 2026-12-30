package errand4s.runtime.kyo

type KIO[A] = bridge4s.KIO[A]

trait KyoInstances extends bridge4s.KyoInstances

object KyoInstances extends KyoInstances
