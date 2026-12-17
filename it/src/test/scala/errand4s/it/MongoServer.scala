package errand4s.it

import org.testcontainers.mongodb.MongoDBContainer
import org.testcontainers.containers.GenericContainer
import org.testcontainers.utility.DockerImageName
import org.testcontainers.containers.wait.strategy.Wait

object MongoServer:
  final class Container(image: String) extends GenericContainer[Container](DockerImageName.parse(image))

  private val Port  = 27017
  private val Image = sys.env.getOrElse("ERRAND4S_MONGO_IMAGE", "mongo:8.2")

  lazy val standalone: String =
    val server = Container(Image)
      .withExposedPorts(Port)
      .withCommand("--setParameter", "enableTestCommands=1")
      .waitingFor(Wait.forLogMessage("(?i).*waiting for connections.*", 1))

    server.start()
    s"mongodb://${server.getHost}:${server.getMappedPort(Port)}/?directConnection=true"
  end standalone

  lazy val replicaSet: String =
    val server = MongoDBContainer(DockerImageName.parse(Image).asCompatibleSubstituteFor("mongo")).withReplicaSet()

    server.start()
    server.getConnectionString
  end replicaSet
