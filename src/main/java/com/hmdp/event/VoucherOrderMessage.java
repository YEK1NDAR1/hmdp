package com.hmdp.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class VoucherOrderMessage {
    private Long orderId;
    private Long userId;
    private Long voucherId;
}
