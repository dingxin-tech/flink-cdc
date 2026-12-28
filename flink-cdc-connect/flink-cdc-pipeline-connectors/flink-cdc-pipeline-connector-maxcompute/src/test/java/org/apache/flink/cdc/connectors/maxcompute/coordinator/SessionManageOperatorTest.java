/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.maxcompute.coordinator;

import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryRecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.connectors.maxcompute.common.Constant;
import org.apache.flink.cdc.connectors.maxcompute.coordinator.message.CreateSessionRequest;
import org.apache.flink.cdc.connectors.maxcompute.coordinator.message.CreateSessionResponse;
import org.apache.flink.cdc.connectors.maxcompute.options.MaxComputeOptions;
import org.apache.flink.cdc.connectors.maxcompute.utils.TypeConvertUtils;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import com.aliyun.odps.PartitionSpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for {@link SessionManageOperator}. */
class SessionManageOperatorTest {

    @AfterEach
    void tearDown() {
        SessionManageOperator.instance = null;
    }

    @Test
    void testExtractPartitionByColumnName() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT())
                        .physicalColumn("pt", DataTypes.STRING())
                        .physicalColumn("name", DataTypes.STRING())
                        .physicalColumn("dt", DataTypes.STRING())
                        .partitionKey("pt", "dt")
                        .build();
        BinaryRecordDataGenerator dataGenerator =
                new BinaryRecordDataGenerator((RowType) schema.toRowDataType());
        BinaryRecordData record =
                dataGenerator.generate(
                        new Object[] {
                            1,
                            BinaryStringData.fromString("hangzhou"),
                            BinaryStringData.fromString("Alice"),
                            BinaryStringData.fromString("20260728")
                        });

        SessionManageOperator operator =
                new SessionManageOperator(mock(MaxComputeOptions.class), new OperatorID());
        operator.open();
        TableId tableId = TableId.tableId("test_table");
        Map<TableId, Schema> schemaMaps = getField(operator, "schemaMaps");
        Map<TableId, List<RecordData.FieldGetter>> fieldGetterMaps =
                getField(operator, "fieldGetterMaps");
        schemaMaps.put(tableId, schema);
        fieldGetterMaps.put(tableId, TypeConvertUtils.createFieldGetters(schema));

        PartitionSpec expected = new PartitionSpec();
        expected.set("pt", "hangzhou");
        expected.set("dt", "20260728");

        assertThat(operator.extractPartition(record, tableId))
                .isEqualTo(expected.toString(true, true));
    }

    @Test
    void testExtractPartitionFromUnpartitionedTable() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT())
                        .physicalColumn("name", DataTypes.STRING())
                        .build();
        BinaryRecordDataGenerator dataGenerator =
                new BinaryRecordDataGenerator((RowType) schema.toRowDataType());
        BinaryRecordData record =
                dataGenerator.generate(new Object[] {1, BinaryStringData.fromString("Alice")});

        SessionManageOperator operator =
                new SessionManageOperator(mock(MaxComputeOptions.class), new OperatorID());
        operator.open();
        TableId tableId = TableId.tableId("test_table");
        Map<TableId, Schema> schemaMaps = getField(operator, "schemaMaps");
        schemaMaps.put(tableId, schema);

        assertThat(operator.extractPartition(record, tableId)).isNull();
    }

    @Test
    void testExtractPartitionFailsForMissingPartitionColumn() throws Exception {
        Schema schema = mock(Schema.class);
        when(schema.partitionKeys()).thenReturn(Collections.singletonList("missing_pt"));
        when(schema.getColumnCount()).thenReturn(1);
        when(schema.getColumnNames()).thenReturn(Collections.singletonList("id"));

        SessionManageOperator operator =
                new SessionManageOperator(mock(MaxComputeOptions.class), new OperatorID());
        operator.open();
        TableId tableId = TableId.tableId("test_table");
        Map<TableId, Schema> schemaMaps = getField(operator, "schemaMaps");
        Map<TableId, List<RecordData.FieldGetter>> fieldGetterMaps =
                getField(operator, "fieldGetterMaps");
        schemaMaps.put(tableId, schema);
        fieldGetterMaps.put(tableId, Collections.emptyList());

        assertThatThrownBy(() -> operator.extractPartition(mock(RecordData.class), tableId))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("missing_pt");
    }

    @Test
    void testUpdateMovesKeyBetweenPartitionSessions() throws Exception {
        List<DataChangeEvent> events = routeUpdate(true, 10, 20);
        assertThat(events)
                .extracting(DataChangeEvent::op)
                .containsExactly(OperationType.DELETE, OperationType.UPDATE);
        DataChangeEvent delete = events.get(0);
        DataChangeEvent update = events.get(1);
        assertThat(delete.before()).isSameAs(update.before());
        assertThat(delete.meta())
                .containsEntry(Constant.MAXCOMPUTE_PARTITION_NAME, "ds='10'")
                .containsEntry(Constant.TUNNEL_SESSION_ID, "session:ds='10'")
                .containsEntry("source", "test");
        assertThat(update.meta())
                .containsEntry(Constant.MAXCOMPUTE_PARTITION_NAME, "ds='20'")
                .containsEntry(Constant.TUNNEL_SESSION_ID, "session:ds='20'");
    }

    @Test
    void testUpdateWithoutPartitionMoveDoesNotDelete() throws Exception {
        assertThat(routeUpdate(true, 20, 20))
                .extracting(DataChangeEvent::op)
                .containsExactly(OperationType.UPDATE);
        assertThat(routeUpdate(false, 10, 20))
                .extracting(DataChangeEvent::op)
                .containsExactly(OperationType.UPDATE);
        assertThat(routeUpdate(true, null, 20))
                .extracting(DataChangeEvent::op)
                .containsExactly(OperationType.UPDATE);
    }

    @SuppressWarnings("unchecked")
    private List<DataChangeEvent> routeUpdate(boolean keyed, Integer oldPartition, int newPartition)
            throws Exception {
        TableId table = TableId.tableId("orders");
        Schema.Builder builder =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.INT())
                        .physicalColumn("ds", DataTypes.INT())
                        .physicalColumn("amount", DataTypes.INT())
                        .partitionKey("ds");
        if (keyed) {
            builder.primaryKey("id");
        }
        Schema schema = builder.build();
        List<DataChangeEvent> events = new ArrayList<>();
        Output<StreamRecord<Event>> collector = mock(Output.class);
        doAnswer(
                        invocation -> {
                            StreamRecord<Event> record = invocation.getArgument(0);
                            if (record.getValue() instanceof DataChangeEvent) {
                                events.add((DataChangeEvent) record.getValue());
                            }
                            return null;
                        })
                .when(collector)
                .collect(any(StreamRecord.class));
        SessionManageOperator operator =
                new SessionManageOperator(mock(MaxComputeOptions.class), new OperatorID()) {
                    @Override
                    public void open() throws Exception {
                        super.open();
                        output = collector;
                    }

                    @Override
                    public CoordinationResponse sendRequestToOperator(CoordinationRequest request) {
                        return new CreateSessionResponse(
                                "session:"
                                        + ((CreateSessionRequest) request)
                                                .getIdentifier()
                                                .getPartitionName());
                    }
                };
        operator.open();
        operator.processElement(new StreamRecord<>(new CreateTableEvent(table, schema)));
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator((RowType) schema.toRowDataType());
        RecordData before =
                oldPartition == null
                        ? null
                        : generator.generate(new Object[] {1, oldPartition, 99});
        RecordData after = generator.generate(new Object[] {1, newPartition, 100});
        Map<String, String> meta = new HashMap<>();
        meta.put("source", "test");
        operator.processElement(
                new StreamRecord<>(DataChangeEvent.updateEvent(table, before, after, meta)));
        return events;
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object target, String fieldName)
            throws ReflectiveOperationException {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return (T) field.get(target);
    }
}
