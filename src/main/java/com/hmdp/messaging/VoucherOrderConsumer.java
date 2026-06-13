package com.hmdp.messaging;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.event.VoucherOrderMessage;
import com.hmdp.service.IVoucherOrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class VoucherOrderConsumer {

    private final IVoucherOrderService voucherOrderService;

    public VoucherOrderConsumer(IVoucherOrderService voucherOrderService) {
        this.voucherOrderService = voucherOrderService;
    }

    @KafkaListener(topics = "${hmdp.kafka.topics.voucher-order}")
    public void consume(VoucherOrderMessage message) {
        if (message == null || message.getOrderId() == null
                || message.getUserId() == null || message.getVoucherId() == null) {
            throw new IllegalArgumentException("Invalid voucher order event");
        }

        VoucherOrder voucherOrder = new VoucherOrder()
                .setId(message.getOrderId())
                .setUserId(message.getUserId())
                .setVoucherId(message.getVoucherId());
        voucherOrderService.createVoucherOrder(voucherOrder);
        log.info("Voucher order event consumed: orderId={}", message.getOrderId());
    }
}
