package errand4s.mongo

final class UnsupportedMongoVersion(message: String) extends RuntimeException(message)

final class TransactionsUnavailable(message: String) extends RuntimeException(message)

final class IndexConflict(message: String, cause: Throwable = null) extends RuntimeException(message, cause)
