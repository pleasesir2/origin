package org.playmore.api.verticle.db;

import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteError;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.MongoBulkWriteException;
import org.bson.BsonDocument;
import org.junit.Test;
import org.playmore.api.db.UpdateGuardMissException;
import org.playmore.api.verticle.db.PersistWriteClassifier.WriteOutcome;

import java.net.SocketException;
import java.util.List;

import static org.junit.Assert.assertTrue;

public class PersistWriteClassifierTest {

    @Test
    public void onlyInvalidUpdateCodesAreTerminal() {
        assertTrue(PersistWriteClassifier.classify(write(40)) instanceof WriteOutcome.Invalid);
        assertTrue(PersistWriteClassifier.classify(write(28)) instanceof WriteOutcome.Invalid);
        assertTrue(PersistWriteClassifier.classify(write(89)) instanceof WriteOutcome.Retryable);
        assertTrue(PersistWriteClassifier.classify(new RuntimeException(new SocketException("reset")))
                instanceof WriteOutcome.Retryable);
        assertTrue(PersistWriteClassifier.classify(new RuntimeException("connection reset by peer"))
                instanceof WriteOutcome.Retryable);
        assertTrue(PersistWriteClassifier.nonRetryable(write(14)));
        assertTrue(PersistWriteClassifier.nonRetryable(write(121)));
        assertTrue(PersistWriteClassifier.nonRetryable(write(11000)));
        assertTrue(!PersistWriteClassifier.nonRetryable(write(91)));
        assertTrue(PersistWriteClassifier.classify(new UpdateGuardMissException("miss"))
                instanceof WriteOutcome.GuardMiss);
        assertTrue(!PersistWriteClassifier.nonRetryable(new UpdateGuardMissException("miss")));
        assertTrue(PersistWriteClassifier.nonRetryable(bulk(40)));
        assertTrue(!PersistWriteClassifier.nonRetryable(bulk(89)));
    }

    private static MongoWriteException write(int code) {
        return new MongoWriteException(new WriteError(code, "mongo", new BsonDocument()), new ServerAddress());
    }

    private static MongoBulkWriteException bulk(int code) {
        return new MongoBulkWriteException(
                BulkWriteResult.acknowledged(0, 0, 0, 0, List.of(), List.of()),
                List.of(new BulkWriteError(code, "mongo", new BsonDocument(), 0)),
                null,
                new ServerAddress());
    }
}
