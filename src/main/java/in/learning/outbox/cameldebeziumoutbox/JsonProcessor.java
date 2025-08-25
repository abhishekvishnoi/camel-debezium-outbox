package in.learning.outbox.cameldebeziumoutbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.springframework.stereotype.Component;


@Component
public class JsonProcessor implements Processor {

    @Override
    public void process(Exchange exchange) throws Exception {

        ObjectMapper objectMapper = new ObjectMapper();
        OutboxEvent json = exchange.getIn().getBody(OutboxEvent.class);
        // User user = objectMapper.readValue(json, User.class);

    }
}
