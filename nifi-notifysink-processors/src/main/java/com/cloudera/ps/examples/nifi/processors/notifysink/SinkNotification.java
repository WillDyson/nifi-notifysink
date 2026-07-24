package com.cloudera.ps.examples.nifi.processors.notifysink;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.nifi.annotation.behavior.DynamicProperties;
import org.apache.nifi.annotation.behavior.DynamicProperty;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.ProcessorInitializationContext;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.record.sink.RecordSinkService;
import org.apache.nifi.serialization.SimpleRecordSchema;
import org.apache.nifi.serialization.record.MapRecord;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.serialization.record.RecordField;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.serialization.record.RecordSchema;
import org.apache.nifi.serialization.record.RecordSet;

@Tags({ "sink" })
@CapabilityDescription("Sends notification updates to a configured record sink")
@DynamicProperties({
    @DynamicProperty(
        name = "Field name in notification record",
        value = "Field value in notification record",
        description = "Custom properties define the generated record used for the notification record sink"
    )
})
public class SinkNotification extends AbstractProcessor {
    public static final PropertyDescriptor SINK_SERVICE = new PropertyDescriptor.Builder()
            .name("Record Sink Service")
            .description("Record Sink Service used to send notification")
            .required(true)
            .identifiesControllerService(RecordSinkService.class)
            .build();

    public static final PropertyDescriptor COMPONENT_UUID_FIELD = new PropertyDescriptor
            .Builder()
            .name("Component UUID field")
            .displayName("Component UUID field")
            .description("Save the SinkNotification component UUID under a field of this given name")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("success relationship")
            .build();

    public static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("failure relationship")
            .build();

    private List<PropertyDescriptor> descriptors;

    private Set<Relationship> relationships;

    private String componentUUID;

    private RecordSchema schema;

    @Override
    protected void init(final ProcessorInitializationContext context) {
        descriptors = List.of(SINK_SERVICE, COMPONENT_UUID_FIELD);

        relationships = Set.of(REL_SUCCESS, REL_FAILURE);

        componentUUID = context.getIdentifier();
    }

    @Override
    public Set<Relationship> getRelationships() {
        return relationships;
    }

    @Override
    public final List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return descriptors;
    }

    @Override
    protected PropertyDescriptor getSupportedDynamicPropertyDescriptor(String propertyDescriptorName) {
        return new PropertyDescriptor.Builder()
            .name(propertyDescriptorName)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .required(false)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .dynamic(true)
            .build();
    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) {
        List<RecordField> fieldSchema =
            context.getProperties().entrySet().stream()
                .filter(e -> e.getKey().isDynamic())
                .map(e -> new RecordField(e.getKey().getName(), RecordFieldType.STRING.getDataType()))
                .collect(Collectors.toList());

        if (context.getProperty(COMPONENT_UUID_FIELD).isSet()) {
            fieldSchema.add(new RecordField(context.getProperty(COMPONENT_UUID_FIELD).evaluateAttributeExpressions().getValue(), RecordFieldType.STRING.getDataType()));
        }

        schema = new SimpleRecordSchema(fieldSchema);
    }

    @Override
    public void onTrigger(ProcessContext context, ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final RecordSinkService recordSinkService = context.getProperty(SINK_SERVICE)
                .asControllerService(RecordSinkService.class);

        HashMap<String, Object> fields = new HashMap<>(context.getProperties().entrySet().stream()
            .filter(e -> e.getKey().isDynamic())
            .collect(Collectors.toMap(
                e -> e.getKey().getName(), 
                e -> context.getProperty(e.getKey()).evaluateAttributeExpressions(flowFile).getValue()
            )));

        if (context.getProperty(COMPONENT_UUID_FIELD).isSet()) {
            fields.put(context.getProperty(COMPONENT_UUID_FIELD).evaluateAttributeExpressions().getValue(), componentUUID);
        }

        Record notificationRecord = new MapRecord(schema, fields);

        try {
            recordSinkService.sendData(RecordSet.of(schema, notificationRecord), new HashMap<>(flowFile.getAttributes()), false);

            session.transfer(flowFile, REL_SUCCESS);
            session.commitAsync();
        } catch (IOException e) {
            getLogger().error("Failed to send notification using the sink service", e);

            session.transfer(flowFile, REL_FAILURE);
        }
    }
}