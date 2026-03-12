package com.amazonaws.services.msf;

import com.amazonaws.services.msf.model.AttackAnalysis;
import com.amazonaws.services.msf.model.NetworkEvent;
import com.amazonaws.services.msf.operator.AnomalyDetector;
import com.amazonaws.services.msf.serde.AttackAnalysisSerializationSchema;
import com.amazonaws.services.msf.serde.NetworkEventDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.aws.config.AWSConfigConstants;
import org.apache.flink.connector.kinesis.sink.KinesisStreamsSink;
import org.apache.flink.connector.kinesis.source.KinesisStreamsSource;
import org.apache.flink.connector.kinesis.source.config.KinesisSourceConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

public class StreamingJob {

    private static final Logger LOG = LoggerFactory.getLogger(StreamingJob.class);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60_000);

        ParameterTool params = ParameterTool.fromArgs(args);
        String sourceStreamArn = params.get("source-stream-arn",
                System.getenv().getOrDefault("SOURCE_STREAM_ARN",
                        "arn:aws:kinesis:us-east-1:123456789012:stream/source-stream"));
        String targetStreamName = params.get("target-stream-name",
                System.getenv().getOrDefault("TARGET_STREAM_NAME", "target-stream"));
        String awsRegion = params.get("aws-region",
                System.getenv().getOrDefault("AWS_REGION", "us-east-1"));

        // Configure Source
        Configuration sourceConfig = new Configuration();
        sourceConfig.set(KinesisSourceConfigOptions.STREAM_INITIAL_POSITION,
                KinesisSourceConfigOptions.InitialPosition.TRIM_HORIZON);

        KinesisStreamsSource<NetworkEvent> kdsSource = KinesisStreamsSource.<NetworkEvent>builder()
                .setStreamArn(sourceStreamArn)
                .setSourceConfig(sourceConfig)
                .setDeserializationSchema(new NetworkEventDeserializationSchema())
                .build();

        DataStream<NetworkEvent> sourceStream = env
                .fromSource(kdsSource,
                        WatermarkStrategy.<NetworkEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((event, ts) -> event.getTimestampStart())
                                .withIdleness(Duration.ofSeconds(30)),
                        "Kinesis Source")
                .uid("kinesis-source");

        // Filter null events from deserialization errors
        DataStream<NetworkEvent> validEvents = sourceStream
                .filter(event -> event != null)
                .uid("null-filter");

        // Detect anomalies keyed by destination IP
        DataStream<AttackAnalysis> anomalies = validEvents
                .keyBy(NetworkEvent::getIpDst)
                .process(new AnomalyDetector())
                .uid("anomaly-detector");

        // Configure Sink
        Properties sinkProperties = new Properties();
        sinkProperties.put(AWSConfigConstants.AWS_REGION, awsRegion);

        KinesisStreamsSink<AttackAnalysis> kdsSink = KinesisStreamsSink.<AttackAnalysis>builder()
                .setKinesisClientProperties(sinkProperties)
                .setSerializationSchema(new AttackAnalysisSerializationSchema())
                .setPartitionKeyGenerator(analysis -> analysis.getTargetIp())
                .setStreamName(targetStreamName)
                .setFailOnError(false)
                .setMaxBatchSize(500)
                .setMaxInFlightRequests(50)
                .setMaxBufferedRequests(10_000)
                .setMaxBatchSizeInBytes(5 * 1024 * 1024)
                .setMaxTimeInBufferMS(5000)
                .setMaxRecordSizeInBytes(1 * 1024 * 1024)
                .build();

        anomalies.sinkTo(kdsSink).uid("kinesis-sink");

        env.execute("Flink Anomaly Detection");
    }
}
