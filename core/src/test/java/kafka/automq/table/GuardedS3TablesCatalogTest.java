package kafka.automq.table;

import kafka.automq.table.utils.TableCreation;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.AccessDeniedException;
import software.amazon.awssdk.services.s3tables.model.ConflictException;
import software.amazon.awssdk.services.s3tables.model.CreateTableRequest;
import software.amazon.awssdk.services.s3tables.model.CreateTableResponse;
import software.amazon.awssdk.services.s3tables.model.DeleteTableRequest;
import software.amazon.awssdk.services.s3tables.model.GetNamespaceRequest;
import software.amazon.awssdk.services.s3tables.model.GetNamespaceResponse;
import software.amazon.awssdk.services.s3tables.model.GetTableMetadataLocationRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableMetadataLocationResponse;
import software.amazon.awssdk.services.s3tables.model.NotFoundException;
import software.amazon.awssdk.services.s3tables.model.UpdateTableMetadataLocationRequest;
import software.amazon.awssdk.services.s3tables.model.UpdateTableMetadataLocationResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("S3Unit")
class GuardedS3TablesCatalogTest {
    private static final TableIdentifier ID = TableIdentifier.of("db", "orders");
    private static final Schema SCHEMA = new Schema(List.of(Types.NestedField.required(1, "id", Types.LongType.get())), Set.of(1));
    private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("id").build();

    @TempDir
    Path warehouse;

    /** A delayed former leader cannot publish after the winner, even if it sees the latest token. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void concurrentCreatorsKeepOneMetadataPointer(boolean pauseBeforeReadingToken) throws Exception {
        Bucket bucket = new Bucket();
        bucket.allocateShell();
        try (GuardedS3TablesCatalog oldLeader = bucket.catalog(); GuardedS3TablesCatalog newLeader = bucket.catalog()) {
            CountDownLatch paused = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            AtomicReference<Thread> oldThread = new AtomicReference<>();
            AtomicInteger reads = new AtomicInteger();

            Runnable pauseOldLeader = () -> {
                paused.countDown();
                await(resume);
            };
            when(bucket.client.getTableMetadataLocation(any(GetTableMetadataLocationRequest.class))).thenAnswer(invocation -> {
                if (pauseBeforeReadingToken && Thread.currentThread() == oldThread.get() && reads.incrementAndGet() == 3) {
                    pauseOldLeader.run();
                }
                return bucket.observe();
            });
            when(bucket.client.updateTableMetadataLocation(any(UpdateTableMetadataLocationRequest.class))).thenAnswer(invocation -> {
                if (!pauseBeforeReadingToken && Thread.currentThread() == oldThread.get()) {
                    pauseOldLeader.run();
                }
                return bucket.publish(invocation.getArgument(0));
            });

            CompletableFuture<Table> delayed = CompletableFuture.supplyAsync(() -> {
                oldThread.set(Thread.currentThread());
                return create(oldLeader, "former");
            });
            try {
                await(paused);
                Table winner = create(newLeader, "current");
                resume.countDown();
                assertEquals(winner.uuid(), delayed.get(5, TimeUnit.SECONDS).uuid());
                assertEquals(winner.uuid(), newLeader.loadTable(ID).uuid());
                assertEquals("current", winner.properties().get("creator"));
                assertEquals(Set.of("id"), winner.schema().identifierFieldNames());
                assertEquals("id", winner.spec().fields().get(0).name());
                assertEquals(1, bucket.published.get());
                verify(bucket.client, times(pauseBeforeReadingToken ? 1 : 2))
                    .updateTableMetadataLocation(any(UpdateTableMetadataLocationRequest.class));
                verify(bucket.client, never()).deleteTable(any(DeleteTableRequest.class));
            } finally {
                resume.countDown();
            }
        }
    }

    /** A timeout after S3 applies the update reloads the initialized table instead of publishing again. */
    @Test
    void lostSuccessResponseAdoptsPublishedTable() throws Exception {
        Bucket bucket = new Bucket();
        when(bucket.client.updateTableMetadataLocation(any(UpdateTableMetadataLocationRequest.class))).thenAnswer(invocation -> {
            bucket.publish(invocation.getArgument(0));
            throw SdkClientException.create("lost response");
        });
        try (GuardedS3TablesCatalog catalog = bucket.catalog()) {
            Table result = create(catalog, "first");
            assertNotNull(result.uuid());
            assertEquals(result.uuid(), catalog.loadTable(ID).uuid());
            assertEquals(1, bucket.published.get());
            verify(bucket.client, never()).deleteTable(any(DeleteTableRequest.class));
        }
    }

    /** A failed initial write leaves the allocated shell available for a later attempt. */
    @Test
    void failedInitialPublicationLeavesShellForRetry() throws Exception {
        Bucket bucket = new Bucket();
        when(bucket.client.updateTableMetadataLocation(any(UpdateTableMetadataLocationRequest.class)))
            .thenThrow(AccessDeniedException.builder().message("permission denied").build())
            .thenAnswer(invocation -> bucket.publish(invocation.getArgument(0)));
        try (GuardedS3TablesCatalog catalog = bucket.catalog()) {
            assertThrows(AccessDeniedException.class, () -> create(catalog, "first"));
            assertEquals(0, bucket.published.get());

            Table result = create(catalog, "retry");
            assertEquals("retry", result.properties().get("creator"));
            assertEquals(1, bucket.published.get());
            verify(bucket.client, times(1)).createTable(any(CreateTableRequest.class));
            verify(bucket.client, never()).deleteTable(any(DeleteTableRequest.class));
        }
    }

    private static Table create(GuardedS3TablesCatalog catalog, String creator) {
        return TableCreation.create(catalog, ID, SCHEMA, SPEC, null, List.of("creator=" + creator));
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "Timed out waiting for concurrent create");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private final class Bucket {
        final S3TablesClient client = mock(S3TablesClient.class);
        final AtomicInteger published = new AtomicInteger();
        private final AtomicReference<GetTableMetadataLocationResponse> pointer = new AtomicReference<>();

        Bucket() {
            when(client.getNamespace(any(GetNamespaceRequest.class))).thenReturn(GetNamespaceResponse.builder().build());
            when(client.getTableMetadataLocation(any(GetTableMetadataLocationRequest.class))).thenAnswer(invocation -> observe());
            when(client.createTable(any(CreateTableRequest.class))).thenAnswer(invocation -> {
                allocateShell();
                return CreateTableResponse.builder().versionToken("empty").build();
            });
            when(client.updateTableMetadataLocation(any(UpdateTableMetadataLocationRequest.class)))
                .thenAnswer(invocation -> publish(invocation.getArgument(0)));
        }

        GuardedS3TablesCatalog catalog() {
            GuardedS3TablesCatalog catalog = new GuardedS3TablesCatalog();
            catalog.setConf(new Configuration());
            catalog.initialize("test", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "test-bucket",
                CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName()), client);
            return catalog;
        }

        void allocateShell() {
            if (!pointer.compareAndSet(null, GetTableMetadataLocationResponse.builder()
                .warehouseLocation(warehouse.toUri().toString()).versionToken("empty").build())) {
                throw ConflictException.builder().build();
            }
        }

        GetTableMetadataLocationResponse observe() {
            GetTableMetadataLocationResponse observed = pointer.get();
            if (observed == null) {
                throw NotFoundException.builder().build();
            }
            return observed;
        }

        UpdateTableMetadataLocationResponse publish(UpdateTableMetadataLocationRequest request) {
            GetTableMetadataLocationResponse observed = observe();
            var next = observed.toBuilder().metadataLocation(request.metadataLocation()).versionToken("published").build();
            if (!observed.versionToken().equals(request.versionToken()) || !pointer.compareAndSet(observed, next)) {
                throw ConflictException.builder().build();
            }
            published.incrementAndGet();
            return UpdateTableMetadataLocationResponse.builder().versionToken(next.versionToken()).build();
        }
    }
}
