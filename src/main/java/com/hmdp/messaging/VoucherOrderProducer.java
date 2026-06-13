package com.hmdp.messaging;

import com.hmdp.event.VoucherOrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class VoucherOrderProducer {

    private final KafkaTemplate<String, VoucherOrderMessage> kafkaTemplate;
    private final String voucherOrderTopic;

    public VoucherOrderProducer(
            KafkaTemplate<String, VoucherOrderMessage> kafkaTemplate,
            @Value("${hmdp.kafka.topics.voucher-order}") String voucherOrderTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.voucherOrderTopic = voucherOrderTopic;
    }

    public void send(VoucherOrderMessage message) {
        try {
            kafkaTemplate.send(voucherOrderTopic, message.getUserId().toString(), message)
                    .get(10, TimeUnit.SECONDS);
            log.info("Voucher order event sent: orderId={}", message.getOrderId());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while sending voucher order event", e);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to send voucher order event", e);
        }
    }
}
