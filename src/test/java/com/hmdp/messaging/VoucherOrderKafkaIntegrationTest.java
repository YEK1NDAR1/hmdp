package com.hmdp.messaging;

import com.hmdp.config.KafkaConfig;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.event.VoucherOrderMessage;
import com.hmdp.service.IVoucherOrderService;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import javax.annotation.Resource;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@DirtiesContext
@EmbeddedKafka(partitions = 3, topics = {
        "hmdp.voucher-order.created",
        "hmdp.voucher-order.created.DLT"
})
@SpringBootTest(
        classes = VoucherOrderKafkaIntegrationTest.TestApplication.class,
        properties = {
                "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
                "hmdp.kafka.topics.voucher-order=hmdp.voucher-order.created"
        }
)
class VoucherOrderKafkaIntegrationTest {

    @Resource
    private VoucherOrderProducer voucherOrderProducer;

    @MockBean
    private IVoucherOrderService voucherOrderService;

    @Test
    void shouldSendAndConsumeVoucherOrderMessage() {
        voucherOrderProducer.send(new VoucherOrderMessage(101L, 202L, 303L));

        verify(voucherOrderService, timeout(10000)).createVoucherOrder(argThat(this::matchesMessage));
    }

    private boolean matchesMessage(VoucherOrder order) {
        return Long.valueOf(101L).equals(order.getId())
                && Long.valueOf(202L).equals(order.getUserId())
                && Long.valueOf(303L).equals(order.getVoucherId());
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import({KafkaConfig.class, VoucherOrderProducer.class, VoucherOrderConsumer.class})
    static class TestApplication {
    }
}
