package errand4s.mongo

import scala.concurrent.duration.FiniteDuration

import errand4s.{InvalidConfiguration, KeyScope}

final class MongoErrandsConfig private (
    val runsCollection: String,
    val schedulesCollection: String,
    val keyScope: KeyScope,
    val retention: FiniteDuration,
    val deadRetention: Option[FiniteDuration],
    val dropPayloadOnFinish: Boolean,
):
  def withRunsCollection(value: String): MongoErrandsConfig =
    if value.trim.isEmpty then throw InvalidConfiguration("runsCollection must not be empty")
    copy(runsCollection = value)

  def withSchedulesCollection(value: String): MongoErrandsConfig =
    if value.trim.isEmpty then throw InvalidConfiguration("schedulesCollection must not be empty")
    copy(schedulesCollection = value)

  def withRetention(value: FiniteDuration): MongoErrandsConfig =
    if value.toMillis < 0 then throw InvalidConfiguration("retention must not be negative")
    copy(retention = value)

  def withDeadRetention(value: FiniteDuration): MongoErrandsConfig =
    if value.toMillis < 0 then throw InvalidConfiguration("deadRetention must not be negative")
    copy(deadRetention = Some(value))

  def withKeyScope(value: KeyScope): MongoErrandsConfig = copy(keyScope = value)
  def withoutDeadRetention: MongoErrandsConfig          = copy(deadRetention = None)
  def withDropPayloadOnFinish: MongoErrandsConfig       = copy(dropPayloadOnFinish = true)
  def withoutDropPayloadOnFinish: MongoErrandsConfig    = copy(dropPayloadOnFinish = false)

  override def toString: String =
    s"MongoErrandsConfig(runsCollection = $runsCollection, schedulesCollection = $schedulesCollection, keyScope = $keyScope, " +
      s"retention = $retention, deadRetention = $deadRetention, dropPayloadOnFinish = $dropPayloadOnFinish)"

  private def copy(
      runsCollection: String = this.runsCollection,
      schedulesCollection: String = this.schedulesCollection,
      keyScope: KeyScope = this.keyScope,
      retention: FiniteDuration = this.retention,
      deadRetention: Option[FiniteDuration] = this.deadRetention,
      dropPayloadOnFinish: Boolean = this.dropPayloadOnFinish,
  ): MongoErrandsConfig =
    new MongoErrandsConfig(runsCollection, schedulesCollection, keyScope, retention, deadRetention, dropPayloadOnFinish)

object MongoErrandsConfig:
  val default: MongoErrandsConfig =
    new MongoErrandsConfig(
      MongoErrands.DefaultRunsCollection,
      MongoErrands.DefaultSchedulesCollection,
      KeyScope.Pending,
      MongoErrands.DefaultRetention,
      None,
      false,
    )
