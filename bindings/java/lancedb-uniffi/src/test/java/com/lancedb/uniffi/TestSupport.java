package com.lancedb.uniffi;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

final class TestSupport {
    static final long TIMEOUT_SECONDS = 30;

    private TestSupport() {}

    static final class ManagedConnection implements AutoCloseable {
        private final Connection connection;

        ManagedConnection(Connection connection) {
            this.connection = connection;
        }

        Connection connection() {
            return connection;
        }

        @Override
        public void close() {
            connection.close();
        }
    }

    static ManagedConnection openConnection() throws Exception {
        Path dir = Files.createTempDirectory("lancedb-uniffi-test-");
        return new ManagedConnection(await(Lancedb.connect(dir.toString())));
    }

    static List<SchemaField> idAndVectorSchema(int dimension) {
        return List.of(
                new SchemaField("id", new DataType.Int64(), false),
                new SchemaField("vector", new DataType.Vector(dimension), false));
    }

    static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    static <E extends Throwable> E awaitFailure(Class<E> errorType, CompletableFuture<?> future)
            throws Exception {
        try {
            await(future);
        } catch (Throwable thrown) {
            Throwable cause = unwrap(thrown);
            if (errorType.isInstance(cause)) {
                return errorType.cast(cause);
            }
            throw new AssertionError(
                    "expected " + errorType.getName() + " but got " + cause.getClass().getName(), cause);
        }
        throw new AssertionError("expected " + errorType.getName() + " but the future completed");
    }

    static String uniqueName(String prefix) {
        return prefix + "-" + UUID.randomUUID();
    }

    private static Throwable unwrap(Throwable thrown) {
        Throwable current = thrown;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
