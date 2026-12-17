package errand4s

trait TxContext[Tx]:
  def transaction: Option[Tx]

object TxContext:
  given inTx: [Tx] => (context: Option[Tx]) => TxContext[Tx] = new TxContext[Tx]:
    def transaction: Option[Tx] = context

  def none[Tx]: TxContext[Tx] = new TxContext[Tx]:
    def transaction: Option[Tx] = None
