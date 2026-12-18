package errand4s.benchmarks

import scala.util.control.NonFatal

import org.bson.{BsonArray, BsonBoolean, BsonDocument, BsonInt32, BsonInt64, BsonString}

import mongo4s.bson.direct.WireCodec
import mongo4s.bson.medeia.MedeiaDocumentCodec
import mongo4s.bson.{BsonDocumentCodec, BsonError}

import scala.jdk.CollectionConverters.given

final case class Recipient(email: String, name: String, timeZone: String) derives WireCodec, MedeiaDocumentCodec

final case class Letter(
    id: String,
    account: String,
    campaign: String,
    template: String,
    locale: String,
    subject: String,
    sender: String,
    replyTo: String,
    priority: Int,
    sendAfter: Long,
    trackOpens: Boolean,
    trackClicks: Boolean,
    recipient: Recipient,
    tags: List[String],
) derives WireCodec, MedeiaDocumentCodec

object Letter:

  def numbered(n: Int): Letter =
    Letter(
      id = s"letter-$n",
      account = s"account-${n % 100}",
      campaign = "december-digest",
      template = "digest-v3",
      locale = "en-US",
      subject = "Your December digest is ready",
      sender = "news@example.com",
      replyTo = "support@example.com",
      priority = n % 3,
      sendAfter = 1797724800000L + n,
      trackOpens = true,
      trackClicks = false,
      recipient = Recipient(s"reader-$n@example.com", s"Reader $n", "Europe/Amsterdam"),
      tags = List("digest", "december", "en"),
    )

  val handWritten: BsonDocumentCodec[Letter] = BsonDocumentCodec.make(toDocument, fromDocument)

  def toDocument(letter: Letter): BsonDocument =
    new BsonDocument()
      .append("id", BsonString(letter.id))
      .append("account", BsonString(letter.account))
      .append("campaign", BsonString(letter.campaign))
      .append("template", BsonString(letter.template))
      .append("locale", BsonString(letter.locale))
      .append("subject", BsonString(letter.subject))
      .append("sender", BsonString(letter.sender))
      .append("replyTo", BsonString(letter.replyTo))
      .append("priority", BsonInt32(letter.priority))
      .append("sendAfter", BsonInt64(letter.sendAfter))
      .append("trackOpens", BsonBoolean.valueOf(letter.trackOpens))
      .append("trackClicks", BsonBoolean.valueOf(letter.trackClicks))
      .append(
        "recipient",
        new BsonDocument()
          .append("email", BsonString(letter.recipient.email))
          .append("name", BsonString(letter.recipient.name))
          .append("timeZone", BsonString(letter.recipient.timeZone)),
      )
      .append("tags", BsonArray(letter.tags.map(BsonString(_)).asJava))

  def fromDocument(document: BsonDocument): Either[BsonError, Letter] =
    try
      val recipient = document.getDocument("recipient")
      Right(
        Letter(
          id = document.getString("id").getValue,
          account = document.getString("account").getValue,
          campaign = document.getString("campaign").getValue,
          template = document.getString("template").getValue,
          locale = document.getString("locale").getValue,
          subject = document.getString("subject").getValue,
          sender = document.getString("sender").getValue,
          replyTo = document.getString("replyTo").getValue,
          priority = document.getInt32("priority").getValue,
          sendAfter = document.getInt64("sendAfter").getValue,
          trackOpens = document.getBoolean("trackOpens").getValue,
          trackClicks = document.getBoolean("trackClicks").getValue,
          recipient = Recipient(
            recipient.getString("email").getValue,
            recipient.getString("name").getValue,
            recipient.getString("timeZone").getValue,
          ),
          tags = document.getArray("tags").getValues.asScala.map(_.asString.getValue).toList,
        )
      )
    catch case NonFatal(error) => Left(BsonError.fromThrowable(error))
  end fromDocument
