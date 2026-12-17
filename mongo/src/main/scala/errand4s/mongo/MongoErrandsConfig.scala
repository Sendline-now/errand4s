package errand4s.mongo

import scala.concurrent.duration.FiniteDuration

import errand4s.{InvalidConfiguration, KeyScope}

final case class MongoErrandsConfig(
    runsCollection: String = MongoErrands.DefaultRunsCollection,
    schedulesCollection: String = MongoErrands.DefaultSchedulesCollection,
    keyScope: KeyScope = KeyScope.Pending,
    retention: FiniteDuration = MongoErrands.DefaultRetention,
    deadRetention: Option[FiniteDuration] = None,
    dropPayloadOnFinish: Boolean = false,
):
  if runsCollection.trim.isEmpty then throw InvalidConfiguration("runsCollection must not be empty")
  if schedulesCollection.trim.isEmpty then throw InvalidConfiguration("schedulesCollection must not be empty")
  if retention.toMillis < 0 then throw InvalidConfiguration("retention must not be negative")
  if deadRetention.exists(_.toMillis < 0) then throw InvalidConfiguration("deadRetention must not be negative")

  def withRunsCollection(value: String): MongoErrandsConfig        = copy(runsCollection = value)
  def withSchedulesCollection(value: String): MongoErrandsConfig   = copy(schedulesCollection = value)
  def withKeyScope(value: KeyScope): MongoErrandsConfig            = copy(keyScope = value)
  def withRetention(value: FiniteDuration): MongoErrandsConfig     = copy(retention = value)
  def withDeadRetention(value: FiniteDuration): MongoErrandsConfig = copy(deadRetention = Some(value))
  def withoutDeadRetention: MongoErrandsConfig                     = copy(deadRetention = None)
  def withDropPayloadOnFinish: MongoErrandsConfig                  = copy(dropPayloadOnFinish = true)
  def withoutDropPayloadOnFinish: MongoErrandsConfig               = copy(dropPayloadOnFinish = false)
