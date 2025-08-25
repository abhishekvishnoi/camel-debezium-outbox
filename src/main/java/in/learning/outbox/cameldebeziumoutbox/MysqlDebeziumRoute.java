package in.learning.outbox.cameldebeziumoutbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

@Component
public class MysqlDebeziumRoute extends RouteBuilder {

    ObjectMapper objectMapper = new ObjectMapper();

    //@Autowired
    JsonProcessor jsonProcessor;

    @Override
    public void configure() throws Exception {

        from("kafka:tutorial.public.outbox?brokers=localhost:9092")
                .log("Event received from Debezium : ${body}")
                .setBody().jsonpathUnpack("$.after.payload", String.class)
                .process(new Processor() {
                    @Override
                    public void process(Exchange exchange) throws Exception {
                        String body = exchange.getIn().getBody(String.class);
                     User outboxEvent =   objectMapper.readValue(body  ,User.class);
                    }
                })
                .log("    with this identifier ${headers.CamelDebeziumIdentifier}")
                .log("    with these source metadata ${headers.CamelDebeziumSourceMetadata}")
                .log("    the event occurred upon this operation '${headers.CamelDebeziumSourceOperation}'")
                .log("    on this database '${headers.CamelDebeziumSourceMetadata[db]}' and this table '${headers.CamelDebeziumSourceMetadata[table]}'")
                .log("    with the key ${headers.CamelDebeziumKey}")
                .log("    the previous value is ${headers.CamelDebeziumBefore}")
                .log("    the ddl sql text is ${headers.CamelDebeziumDdlSQL}");

        /*from("debezium-postgres:dbz-test-1?offsetStorageFileName=/Users/abvishno/Documents/work/codebase/downstreamhealth/camel-debezium/camel-debezium-outbox/camel-debezium-outbox/src/main/resources/offset-file-3.dat" +
                        "&databaseHostname=localhost" +
                        "&databasePort=5432" +
                        "&databaseUser=postgres" +
                        "&databasePassword=postgres" +
                        "&topicPrefix=dbz1" +
                        "&databaseDbname=postgres" +
                        "&tableIncludeList=public.outbox" +
                        "&snapshotMode=no_data"

                //"&databaseServerName=my-app-connector" +
                      // "&databaseHistoryFileFilename=/Users/abvishno/Documents/work/codebase/downstreamhealth/camel-debezium/camel-debezium-outbox/camel-debezium-outbox/src/main/resources/history-file-1.dat"
        )
                .log("Event received from Debezium : ${body}")
                .log("    with this identifier ${headers.CamelDebeziumIdentifier}")
                .log("    with these source metadata ${headers.CamelDebeziumSourceMetadata}")
                .log("    the event occurred upon this operation '${headers.CamelDebeziumSourceOperation}'")
                .log("    on this database '${headers.CamelDebeziumSourceMetadata[db]}' and this table '${headers.CamelDebeziumSourceMetadata[table]}'")
                .log("    with the key ${headers.CamelDebeziumKey}")
                .log("    the previous value is ${headers.CamelDebeziumBefore}")
                .process();*/

    }
}
