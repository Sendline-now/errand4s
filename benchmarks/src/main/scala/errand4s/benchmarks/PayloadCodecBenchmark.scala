package errand4s.benchmarks

import java.util.concurrent.TimeUnit

import org.bson.BsonValue
import org.openjdk.jmh.annotations.*

import errand4s.Codec
import errand4s.mongo.MongoInstances
import mongo4s.bson.medeia.MedeiaInstances

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
class PayloadCodecBenchmark:
  private val letter = Letter.numbered(7)

  private val handWritten: Codec[Letter, BsonValue] = MongoInstances.bsonDocumentCodec[Letter](using Letter.handWritten)
  private val wire: Codec[Letter, BsonValue]        = MongoInstances.wireCodec[Letter]
  private val medeia: Codec[Letter, BsonValue]      = MongoInstances.bsonDocumentCodec[Letter](using MedeiaInstances.fromMedeiaDocumentCodec[Letter])

  private val stored: BsonValue = Letter.toDocument(letter)

  @Setup(Level.Trial)
  def check(): Unit =
    List("hand-written" -> handWritten, "WireCodec" -> wire, "medeia" -> medeia).foreach { (name, codec) =>
      require(codec.decode(stored) == Right(letter), s"$name does not read the stored letter")
      require(codec.encode(letter).flatMap(codec.decode) == Right(letter), s"$name does not read back what it wrote")
    }

  @Benchmark def handWrittenEncode(): Any = handWritten.encode(letter)
  @Benchmark def handWrittenDecode(): Any = handWritten.decode(stored)
  @Benchmark def wireEncode(): Any        = wire.encode(letter)
  @Benchmark def wireDecode(): Any        = wire.decode(stored)
  @Benchmark def medeiaEncode(): Any      = medeia.encode(letter)
  @Benchmark def medeiaDecode(): Any      = medeia.decode(stored)
