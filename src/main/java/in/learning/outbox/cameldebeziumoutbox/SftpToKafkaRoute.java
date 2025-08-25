package in.learning.outbox.cameldebeziumoutbox;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

@Component
public class SftpToKafkaRoute extends RouteBuilder {
    @Override
    public void configure() throws Exception {
        from("sftp://username@host:22/path?password=yourPassword&delete=true")
            .log("Picked up file: ${header.CamelFileName}")
            .choice()
                .when(header("fileType").isEqualTo("xml"))
                    .to("kafka:xml-files-topic?brokers=localhost:9092")
                .when(header("fileType").isEqualTo("json"))
                    .to("kafka:json-files-topic?brokers=localhost:9092")
                .otherwise()
                    .to("kafka:other-files-topic?brokers=localhost:9092")
            .end()
            .log("Sent file content to Kafka topic based on fileType header");
    }
}
