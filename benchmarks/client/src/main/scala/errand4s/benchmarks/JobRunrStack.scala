package errand4s.benchmarks

import java.util.{ArrayList, UUID}
import java.time.{Duration, Instant}

import org.jobrunr.jobs.states.StateName
import org.jobrunr.jobs.mappers.JobMapper
import org.jobrunr.scheduling.JobRequestScheduler
import org.jobrunr.utils.mapper.jackson.JacksonJsonMapper
import org.jobrunr.storage.nosql.mongo.MongoDBStorageProvider
import org.jobrunr.server.{BackgroundJobServer, BackgroundJobServerConfiguration, JobActivator}

import errand4s.benchmarks.jobrunr.{JobRunrLetter, JobRunrLetterHandler, JobRunrRecipient}

import scala.jdk.CollectionConverters.given

final class JobRunrStack(admin: Admin) extends Stack:
  private val json      = JacksonJsonMapper()
  private val storage   = MongoDBStorageProvider(admin.client, Stack.JobRunrBase)
  private val scheduler = JobRequestScheduler(storage)
  private val existing  = UUID.nameUUIDFromBytes(Stack.ExistingKey.getBytes)
  private var server    = Option.empty[BackgroundJobServer]

  storage.setJobMapper(JobMapper(json))

  def enqueueOne(letter: Letter): Any = scheduler.enqueue(JobRunrStack.request(letter))

  def enqueueMany(batch: List[Letter]): Any = scheduler.enqueue(batch.map(JobRunrStack.request).asJava.stream())

  def enqueueExisting(letter: Letter): Any = scheduler.enqueue(existing, JobRunrStack.request(letter))

  def enqueueInTransaction(letter: Letter): Any = throw UnsupportedOperationException("JobRunr cannot join a MongoDB transaction of the application")

  def waiting(): Long = storage.countJobs(StateName.ENQUEUED) + storage.countJobs(StateName.PROCESSING)

  def startWorker(slots: Int, handler: Letter => Unit): Unit =
    JobRunrLetterHandler.onRun = request => handler(JobRunrStack.letter(request))
    val configuration = BackgroundJobServerConfiguration
      .usingStandardBackgroundJobServerConfiguration()
      .andWorkerCount(slots)
      .andPollInterval(Duration.ofNanos(Stack.JobRunrPoll.toNanos))
    val started       = BackgroundJobServer(storage, json, JobRunrStack.Activator, configuration)
    started.start()
    server = Some(started)

  def stopWorker(): Unit =
    server.foreach(_.stop())
    server = None

  def clear(): Unit =
    val later = Instant.now().plusSeconds(3600)
    StateName.values().foreach(state => storage.deleteJobsPermanently(state, later): Unit)

  def close(): Unit =
    stopWorker()
    storage.close()

end JobRunrStack

object JobRunrStack:
  private object Activator extends JobActivator:
    def activateJob[T](kind: Class[T]): T = kind.getDeclaredConstructor().newInstance()

  def request(letter: Letter): JobRunrLetter =
    val request = JobRunrLetter()
    request.id = letter.id
    request.account = letter.account
    request.campaign = letter.campaign
    request.template = letter.template
    request.locale = letter.locale
    request.subject = letter.subject
    request.sender = letter.sender
    request.replyTo = letter.replyTo
    request.priority = letter.priority
    request.sendAfter = letter.sendAfter
    request.trackOpens = letter.trackOpens
    request.trackClicks = letter.trackClicks
    request.recipient = JobRunrRecipient(letter.recipient.email, letter.recipient.name, letter.recipient.timeZone)
    request.tags = ArrayList(letter.tags.asJava)
    request

  def letter(request: JobRunrLetter): Letter =
    Letter(
      id = request.id,
      account = request.account,
      campaign = request.campaign,
      template = request.template,
      locale = request.locale,
      subject = request.subject,
      sender = request.sender,
      replyTo = request.replyTo,
      priority = request.priority,
      sendAfter = request.sendAfter,
      trackOpens = request.trackOpens,
      trackClicks = request.trackClicks,
      recipient = Recipient(request.recipient.email, request.recipient.name, request.recipient.timeZone),
      tags = request.tags.asScala.toList,
    )
