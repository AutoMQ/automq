/*
 * Copyright 2025, AutoMQ HK Limited.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka.automq.table.worker;

import kafka.automq.table.CatalogType;

import com.google.common.collect.ImmutableMap;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("S3Unit")
public class IcebergTableManagerTest {
    private InMemoryCatalog catalog;

    @BeforeEach
    public void setup() {
        catalog = initializeCatalog();
        catalog.createNamespace(Namespace.of("default"));
    }

    @Test
    public void shouldCreateTableOnceAndReuseInstance() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));

        Table table = manager.getTableOrCreate(schema);
        assertNotNull(table);
        assertEquals(table, manager.getTableOrCreate(schema));
    }

    /** A coordinated S3 Tables worker loads an existing table and leaves missing tables to partition 0. */
    @Test
    void coordinatedWorkerDoesNotCreateTable() {
        TableIdentifier id = randomTableId();
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        IcebergTableManager manager = new IcebergTableManager(catalog, id, mock(WorkerConfig.class), CatalogType.S3_TABLES, () -> true);
        assertThrows(NoSuchTableException.class, () -> manager.getTableOrCreate(schema, 0));
        assertFalse(catalog.tableExists(id));

        Table expected = catalog.createTable(id, schema);
        assertEquals(expected.uuid(), manager.getTableOrCreate(schema).uuid());
    }

    /**
     * A UUID mismatch skips schema retries and requires replay with the current catalog table and spec.
     */
    @Test
    public void reloadsCurrentTableAfterSchemaRefreshMismatch() {
        TableIdentifier tableId = randomTableId();
        Catalog lookup = mock(Catalog.class);
        Table stale = mock(Table.class);
        Table current = mock(Table.class);
        Schema oldSchema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Schema newSchema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "label", Types.StringType.get()));
        PartitionSpec currentSpec = PartitionSpec.builderFor(newSchema).identity("id").build();
        when(stale.schema()).thenReturn(oldSchema);
        when(stale.spec()).thenReturn(PartitionSpec.unpartitioned());
        when(current.spec()).thenReturn(currentSpec);
        when(lookup.loadTable(tableId)).thenReturn(stale, current);
        doThrow(new IllegalStateException("Table UUID does not match: current=stale != refreshed=current")).when(stale).refresh();
        IcebergTableManager manager = new IcebergTableManager(lookup, tableId, mock(WorkerConfig.class), CatalogType.S3_TABLES);

        assertThrows(IcebergTableManager.TableUuidMismatchException.class,
            () -> manager.handleSchemaChangesWithFlush(newSchema, () -> { }));
        verify(stale).refresh();
        assertTrue(manager.needsTableReplay());
        assertSame(stale, manager.getTableOrCreate(oldSchema));
        manager.reset();
        assertTrue(manager.needsTableReplay());
        assertNull(manager.spec());
        manager.reloadTable();
        assertSame(current, manager.getTableOrCreate(newSchema));
        assertEquals(currentSpec, manager.spec());
        assertTrue(manager.needsTableReplay());
        manager.completeTableReplay();
        assertFalse(manager.needsTableReplay());
    }

    /**
     * Given an explicit table location, a newly created Iceberg table uses that location.
     */
    @Test
    public void shouldCreateTableAtConfiguredLocation() {
        TableIdentifier tableId = randomTableId();
        String location = "s3://warehouse/custom/table";
        IcebergTableManager manager = newManager(tableId, location);

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));

        Table table = manager.getTableOrCreate(schema);
        assertEquals(location, table.location());
    }

    /**
     * Given an existing Iceberg table, a configured location does not change its location.
     */
    @Test
    public void shouldKeepExistingTableLocation() {
        TableIdentifier tableId = randomTableId();
        String originalLocation = "s3://warehouse/original/table";
        catalog.createTable(tableId, new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())),
            PartitionSpec.unpartitioned(), originalLocation, Map.of());

        IcebergTableManager manager = newManager(tableId, "s3://warehouse/replacement/table");
        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        assertEquals(originalLocation, table.location());
    }

    /**
     * Given a blank location, table creation delegates location selection to the catalog.
     */
    @Test
    public void shouldDelegateBlankLocationToCatalog() {
        TableIdentifier tableId = randomTableId();
        Catalog mockCatalog = mock(Catalog.class);
        Table mockTable = mock(Table.class);
        WorkerConfig config = mock(WorkerConfig.class);
        when(config.location()).thenReturn("  ");
        when(config.partitionBy()).thenReturn(List.of());
        when(config.icebergAutoCreateProperties()).thenReturn(List.of());
        when(mockCatalog.loadTable(eq(tableId))).thenThrow(new NoSuchTableException("Table not found"));
        when(mockCatalog.createTable(eq(tableId), any(), any(), any())).thenReturn(mockTable);

        IcebergTableManager manager = new IcebergTableManager(mockCatalog, tableId, config);
        manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        verify(mockCatalog).createTable(eq(tableId), any(), any(), any());
        verify(mockCatalog, never()).createTable(eq(tableId), any(), any(), any(String.class), any());
    }

    @Test
    public void createsMissingNamespaceBeforeCreatingTable() {
        String namespace = "ns_" + ThreadLocalRandom.current().nextInt(1000, 10000);
        TableIdentifier tableId = TableIdentifier.of(namespace, "table_" + ThreadLocalRandom.current().nextInt(1000, 10000));
        IcebergTableManager manager = newManager(tableId);

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));

        Table table = manager.getTableOrCreate(schema);
        assertNotNull(table);
        // Namespace should now exist and table should be loadable
        assertNotNull(catalog.loadTable(tableId));
    }

    @Test
    public void supportsFieldNamesContainingDots() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name.test", Types.StringType.get()));

        Table table = manager.getTableOrCreate(schema);
        Types.NestedField field = table.schema().findField("name.test");
        assertNotNull(field);
        assertEquals("name.test", field.name());
    }

    @Test
    public void addsPrimitiveColumn() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "email", Types.StringType.get())));

        assertNotNull(updated.schema().findField("email"));
    }

    @Test
    public void promotesPrimitiveColumnType() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get())));

        assertEquals(Types.LongType.get(), updated.schema().findField("id").type());
    }

    @Test
    public void makesColumnOptional() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get())));

        assertTrue(updated.schema().findField("id").isOptional());
    }

    @Test
    public void addsStructColumn() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "address", Types.StructType.of(
                Types.NestedField.optional(3, "street", Types.StringType.get()),
                Types.NestedField.optional(4, "zipCode", Types.IntegerType.get())))));

        Types.NestedField address = updated.schema().findField("address");
        assertNotNull(address);
        assertTrue(address.type().isStructType());
        assertNotNull(updated.schema().findField("address.street"));
        assertNotNull(updated.schema().findField("address.zipCode"));
    }

    @Test
    public void addsNestedFieldInsideStruct() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "address", Types.StructType.of(
                Types.NestedField.optional(3, "street", Types.StringType.get())))));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "address", Types.StructType.of(
                Types.NestedField.optional(3, "street", Types.StringType.get()),
                Types.NestedField.optional(4, "zipCode", Types.IntegerType.get())))));

        assertNotNull(updated.schema().findField("address.zipCode"));
    }

    @Test
    public void addsFieldInsideListElementStruct() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.optional(1, "addresses", Types.ListType.ofOptional(2,
                Types.StructType.of(Types.NestedField.optional(3, "street", Types.StringType.get()))))));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.optional(1, "addresses", Types.ListType.ofOptional(2,
                Types.StructType.of(
                    Types.NestedField.optional(3, "street", Types.StringType.get()),
                    Types.NestedField.optional(4, "zip", Types.IntegerType.get()))))));

        assertNotNull(updated.schema().findField("addresses.element.zip"));
    }

    @Test
    public void addsFieldInsideMapValueStruct() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.optional(1, "attributes", Types.MapType.ofOptional(2, 3,
                Types.StringType.get(),
                Types.StructType.of(Types.NestedField.optional(4, "city", Types.StringType.get()))))));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.optional(1, "attributes", Types.MapType.ofOptional(2, 3,
                Types.StringType.get(),
                Types.StructType.of(
                    Types.NestedField.optional(4, "city", Types.StringType.get()),
                    Types.NestedField.optional(5, "country", Types.StringType.get()))))));

        assertNotNull(updated.schema().findField("attributes.value.country"));
    }

    @Test
    public void promotesFieldInsideListElementStruct() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.optional(1, "addresses", Types.ListType.ofOptional(2,
                Types.StructType.of(Types.NestedField.optional(3, "zip", Types.IntegerType.get()))))));

        Table updated = applyChanges(manager, table, new Schema(
            Types.NestedField.optional(1, "addresses", Types.ListType.ofOptional(2,
                Types.StructType.of(Types.NestedField.optional(3, "zip", Types.LongType.get()))))));

        assertEquals(Types.LongType.get(), updated.schema().findField("addresses.element.zip").type());
    }

    @Test
    public void exposesPartitionSpecAndAllowsReset() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);
        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        assertNotNull(manager.spec(), "Partition spec should be captured after table creation");

        manager.reset();
        Table reloaded = manager.getTableOrCreate(table.schema());
        assertEquals(table.schema().asStruct(), reloaded.schema().asStruct());
    }

    @Test
    public void handleSchemaChangesWithFlushTriggersFlushOnlyWhenNeeded() throws Exception {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);
        manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        Schema newSchema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

        AtomicInteger flushCount = new AtomicInteger();
        boolean changed = manager.handleSchemaChangesWithFlush(newSchema, () -> {
            flushCount.incrementAndGet();
        });
        assertTrue(changed);
        assertEquals(1, flushCount.get());
        assertNotNull(catalog.loadTable(tableId).schema().findField("name"));

        boolean noChange = manager.handleSchemaChangesWithFlush(newSchema, () -> {
            flushCount.incrementAndGet();
        });
        assertFalse(noChange);
        assertEquals(1, flushCount.get());
    }

    @Test
    public void handleSchemaChangesWithFlushPropagatesFlushFailures() throws Exception {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);
        manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get())));

        Schema newSchema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

        assertThrows(IOException.class, () -> manager.handleSchemaChangesWithFlush(newSchema, () -> {
            throw new IOException("flush failed");
        }));

        assertNull(catalog.loadTable(tableId).schema().findField("name"));
    }

    @Test
    public void retriesSchemaCommitOnFailure() {
        TableIdentifier tableId = randomTableId();
        Schema baseSchema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
        Schema updatedSchema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "email", Types.StringType.get()));

        Catalog mockCatalog = mock(Catalog.class);
        Table mockTable = mock(Table.class);
        UpdateSchema mockUpdateSchema = mock(UpdateSchema.class);

        when(mockCatalog.loadTable(eq(tableId))).thenThrow(new NoSuchTableException("Table not found"));
        when(mockCatalog.createTable(eq(tableId), eq(baseSchema), any(), any())).thenReturn(mockTable);
        when(mockTable.schema()).thenReturn(baseSchema);
        when(mockTable.updateSchema()).thenReturn(mockUpdateSchema);
        when(mockUpdateSchema.addColumn("email", Types.StringType.get())).thenReturn(mockUpdateSchema);

        doAnswer(new Answer<Void>() {
            private int count = 0;

            @Override
            public Void answer(InvocationOnMock invocation) {
                if (count < 1) {
                    count++;
                    throw new RuntimeException("Commit Error");
                }
                return null;
            }
        }).when(mockUpdateSchema).commit();

        IcebergTableManager manager = new IcebergTableManager(mockCatalog, tableId, mock(WorkerConfig.class));
        Table table = manager.getTableOrCreate(baseSchema);

        Record record = GenericRecord.create(updatedSchema);
        List<IcebergTableManager.SchemaChange> schemaChanges = manager.checkSchemaChanges(table, record.struct().asSchema());
        assertFalse(schemaChanges.isEmpty());
        manager.applySchemaChange(table, schemaChanges);
    }

    @Test
    public void ignoresOlderRecordMissingColumn() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "email", Types.StringType.get())));

        Schema olderSchema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

        Record record = GenericRecord.create(olderSchema);
        List<IcebergTableManager.SchemaChange> schemaChanges = manager.checkSchemaChanges(table, record.struct().asSchema());
        assertTrue(schemaChanges.isEmpty());
        assertNotNull(catalog.loadTable(tableId).schema().findField("email"));
    }

    @Test
    public void ignoresOlderRecordWhenFieldAlreadyOptional() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get())));

        Schema olderSchema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

        Record record = GenericRecord.create(olderSchema);
        List<IcebergTableManager.SchemaChange> schemaChanges = manager.checkSchemaChanges(table, record.struct().asSchema());
        assertTrue(schemaChanges.isEmpty());
        assertTrue(catalog.loadTable(tableId).schema().findField("id").isOptional());
    }

    @Test
    public void ignoresOlderRecordWhenTypeAlreadyPromoted() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get())));

        Schema olderSchema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

        Record record = GenericRecord.create(olderSchema);
        List<IcebergTableManager.SchemaChange> schemaChanges = manager.checkSchemaChanges(table, record.struct().asSchema());
        assertTrue(schemaChanges.isEmpty());
        assertEquals(Types.LongType.get(), catalog.loadTable(tableId).schema().findField("id").type());
    }

    @Test
    public void doesNothingWhenSchemasMatch() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Table table = manager.getTableOrCreate(schema);

        Record record = GenericRecord.create(schema);
        List<IcebergTableManager.SchemaChange> schemaChanges = manager.checkSchemaChanges(table, record.struct().asSchema());
        assertTrue(schemaChanges.isEmpty());
    }

    /**
     * Given a table without identifiers, ensureIdentifierFields commits the expected identifier field IDs.
     */
    @Test
    public void setsIdentifierFieldsWhenTableHasNone() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);
        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "region_id", Types.StringType.get()),
            Types.NestedField.required(2, "user_id", Types.LongType.get())));

        manager.ensureIdentifierFields(table, Set.of("region_id", "user_id"));

        Table updatedTable = catalog.loadTable(tableId);
        assertEquals(Set.of(
            updatedTable.schema().findField("region_id").fieldId(),
            updatedTable.schema().findField("user_id").fieldId()
        ), updatedTable.schema().identifierFieldIds());
    }

    /**
     * Given a table with stale identifiers, ensureIdentifierFields replaces them with the expected set.
     */
    @Test
    public void updatesExistingIdentifierFields() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);
        Table table = manager.getTableOrCreate(new Schema(
            List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.required(2, "user_id", Types.LongType.get())),
            Set.of(1)));

        manager.ensureIdentifierFields(table, Set.of("user_id"));

        Table updatedTable = catalog.loadTable(tableId);
        assertEquals(Set.of(updatedTable.schema().findField("user_id").fieldId()),
            updatedTable.schema().identifierFieldIds());
    }

    @Test
    public void skipsDuplicateNestedAdditions() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Table table = manager.getTableOrCreate(new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "address", Types.StructType.of(
                Types.NestedField.optional(3, "street", Types.StringType.get())))));

        List<IcebergTableManager.SchemaChange> schemaChanges = List.of(
            new IcebergTableManager.SchemaChange(IcebergTableManager.SchemaChange.ChangeType.ADD_COLUMN,
                "street", Types.StringType.get(), "address"),
            new IcebergTableManager.SchemaChange(IcebergTableManager.SchemaChange.ChangeType.ADD_COLUMN,
                "zipCode", Types.IntegerType.get(), "address"));

        manager.applySchemaChange(table, schemaChanges);

        Table updatedTable = catalog.loadTable(tableId);
        Types.NestedField addressField = updatedTable.schema().findField("address");
        assertNotNull(addressField);
        List<Types.NestedField> nestedFields = addressField.type().asStructType().fields();
        assertEquals(2, nestedFields.size());
        assertNotNull(updatedTable.schema().findField("address.street"));
        assertNotNull(updatedTable.schema().findField("address.zipCode"));
    }

    @Test
    public void skipsMakeOptionalAndPromoteWhenAlreadyApplied() {
        TableIdentifier tableId = randomTableId();
        IcebergTableManager manager = newManager(tableId);

        Schema tableSchema = new Schema(
            Types.NestedField.optional(1, "name", Types.StringType.get()),
            Types.NestedField.required(2, "id", Types.LongType.get()));

        Table mockTable = mock(Table.class);
        UpdateSchema mockUpdateSchema = mock(UpdateSchema.class);
        when(mockTable.schema()).thenReturn(tableSchema);
        when(mockTable.updateSchema()).thenReturn(mockUpdateSchema);

        List<IcebergTableManager.SchemaChange> schemaChanges = List.of(
            new IcebergTableManager.SchemaChange(IcebergTableManager.SchemaChange.ChangeType.MAKE_OPTIONAL,
                "name", null, null),
            new IcebergTableManager.SchemaChange(IcebergTableManager.SchemaChange.ChangeType.PROMOTE_TYPE,
                "id", Types.LongType.get(), null));

        manager.applySchemaChange(mockTable, schemaChanges);

        verify(mockUpdateSchema, never()).makeColumnOptional("name");
        verify(mockUpdateSchema, never()).updateColumn(eq("id"), any());
        verify(mockUpdateSchema, never()).commit();
    }

    private Table applyChanges(IcebergTableManager manager, Table table, Schema newSchema) {
        Record record = GenericRecord.create(newSchema);
        List<IcebergTableManager.SchemaChange> schemaChanges = manager.checkSchemaChanges(table, record.struct().asSchema());
        assertFalse(schemaChanges.isEmpty(), "Expected schema changes to be detected");
        manager.applySchemaChange(table, schemaChanges);
        return catalog.loadTable(manager.tableId());
    }

    @Test
    public void shouldSetAutoCreatePropertiesWhenConfigured() {
        TableIdentifier tableId = randomTableId();
        List<String> props = List.of("write.metadata.delete-after-commit.enabled=true", "write.object-storage.enabled=true");
        IcebergTableManager manager = newManager(tableId, props);

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));

        Table table = manager.getTableOrCreate(schema);
        assertNotNull(table);
        assertEquals("true", table.properties().get(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED));
        assertEquals("true", table.properties().get(TableProperties.OBJECT_STORE_ENABLED));
    }

    @Test
    public void shouldOmitObjectStoreEnabledWhenExcludedFromProperties() {
        TableIdentifier tableId = randomTableId();
        List<String> props = List.of("write.metadata.delete-after-commit.enabled=true");
        IcebergTableManager manager = newManager(tableId, props);

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));

        Table table = manager.getTableOrCreate(schema);
        assertNotNull(table);
        assertEquals("true", table.properties().get(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED));
        assertNull(table.properties().get(TableProperties.OBJECT_STORE_ENABLED));
    }

    private IcebergTableManager newManager(TableIdentifier tableId) {
        return newManager(tableId, List.of("write.metadata.delete-after-commit.enabled=true", "write.object-storage.enabled=true"));
    }

    private IcebergTableManager newManager(TableIdentifier tableId, String location) {
        WorkerConfig config = mock(WorkerConfig.class);
        when(config.location()).thenReturn(location);
        when(config.icebergAutoCreateProperties()).thenReturn(List.of(
            "write.metadata.delete-after-commit.enabled=true", "write.object-storage.enabled=true"));
        return new IcebergTableManager(catalog, tableId, config);
    }

    private IcebergTableManager newManager(TableIdentifier tableId, List<String> autoCreateProperties) {
        WorkerConfig config = mock(WorkerConfig.class);
        when(config.icebergAutoCreateProperties()).thenReturn(autoCreateProperties);
        return new IcebergTableManager(catalog, tableId, config);
    }

    private TableIdentifier randomTableId() {
        return TableIdentifier.of("default", "table_" + ThreadLocalRandom.current().nextInt(1000, 10000));
    }

    private InMemoryCatalog initializeCatalog() {
        InMemoryCatalog inMemoryCatalog = new InMemoryCatalog();
        inMemoryCatalog.initialize("test", ImmutableMap.of());
        return inMemoryCatalog;
    }
}
