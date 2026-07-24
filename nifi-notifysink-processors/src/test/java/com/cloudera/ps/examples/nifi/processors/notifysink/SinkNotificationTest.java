package com.cloudera.ps.examples.nifi.processors.notifysink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;

import org.apache.nifi.record.sink.MockRecordSinkService;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class SinkNotificationTest {
    private TestRunner testRunner;
    private MockRecordSinkService mockRecordSinkService;

    @BeforeEach
    public void init() {
        testRunner = TestRunners.newTestRunner(SinkNotification.class);
        mockRecordSinkService = new MockRecordSinkService();
        testRunner.setProperty(SinkNotification.SINK_SERVICE, "MockRecordSinkService");
    }

    @Test
    public void simpleNotification() throws Exception {
        testRunner.addControllerService("MockRecordSinkService", mockRecordSinkService);
        testRunner.enableControllerService(mockRecordSinkService);
        testRunner.setProperty("property1", "${attr1}");
        testRunner.setProperty("property2", "value2");
        testRunner.setProperty("property3", "3");
        testRunner.enqueue("content", Map.of("attr1", "value1"));
        testRunner.run();

        testRunner.assertAllFlowFilesTransferred(SinkNotification.REL_SUCCESS, 1);
        List<Map<String, Object>> rows = mockRecordSinkService.getRows();
        assertEquals(1, rows.size());
        Map<String, Object> row = rows.get(0);
        assertEquals(Map.of("property1", "value1", "property2", "value2", "property3", "3"), row);
    }

    @Test
    public void simpleNotificationWithUUID() throws Exception {
        testRunner.addControllerService("MockRecordSinkService", mockRecordSinkService);
        testRunner.enableControllerService(mockRecordSinkService);
        testRunner.setProperty("property1", "${attr1}");
        testRunner.setProperty("property2", "value2");
        testRunner.setProperty("property3", "3");
        testRunner.setProperty(SinkNotification.COMPONENT_UUID_FIELD, "component-uuid");
        testRunner.enqueue("content", Map.of("attr1", "value1"));
        testRunner.run();

        testRunner.assertAllFlowFilesTransferred(SinkNotification.REL_SUCCESS, 1);
        List<Map<String, Object>> rows = mockRecordSinkService.getRows();
        assertEquals(1, rows.size());
        Map<String, Object> row = rows.get(0);
        String componentUUID = testRunner.getProcessor().getIdentifier();
        assertEquals(Map.of("property1", "value1", "property2", "value2", "property3", "3", "component-uuid", componentUUID), row);
    }
}
