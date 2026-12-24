package errand4s.mongo

import org.bson.BsonValue

import errand4s.Errands

type BsonErrands[F[*], Tx] = Errands[F, Tx] { type Encoded = BsonValue }
