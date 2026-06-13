package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.event.VoucherOrderMessage;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.messaging.VoucherOrderProducer;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.util.Collections;

@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder>
        implements IVoucherOrderService {

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;
    private static final DefaultRedisScript<Long> SECKILL_ROLLBACK_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        SECKILL_ROLLBACK_SCRIPT = new DefaultRedisScript<>();
        SECKILL_ROLLBACK_SCRIPT.setLocation(new ClassPathResource("seckill_rollback.lua"));
        SECKILL_ROLLBACK_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private VoucherOrderProducer voucherOrderProducer;

    @Override
    public Result seckillVoucher(Long voucherId) {
        UserDTO user = UserHolder.getUser();
        Long orderId = redisIdWorker.nextId("order");
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(),
                user.getId().toString()
        );

        if (result == null) {
            return Result.fail("秒杀服务暂时不可用");
        }
        if (result != 0) {
            return Result.fail(result == 1 ? "库存不足" : "禁止重复下单");
        }

        try {
            voucherOrderProducer.send(new VoucherOrderMessage(orderId, user.getId(), voucherId));
            return Result.ok(orderId);
        } catch (RuntimeException e) {
            rollbackReservation(voucherId, user.getId());
            log.error("Failed to publish voucher order event, reservation rolled back: orderId={}", orderId, e);
            return Result.fail("下单请求发送失败，请稍后重试");
        }
    }

    private void rollbackReservation(Long voucherId, Long userId) {
        stringRedisTemplate.execute(
                SECKILL_ROLLBACK_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(),
                userId.toString()
        );
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result getResult(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        Long count = lambdaQuery()
                .eq(VoucherOrder::getVoucherId, voucherId)
                .eq(VoucherOrder::getUserId, userId)
                .count();
        if (count > 0) {
            return Result.fail("禁止重复购买");
        }

        if (!deductStock(voucherId)) {
            return Result.fail("库存不足");
        }

        VoucherOrder voucherOrder = new VoucherOrder()
                .setId(redisIdWorker.nextId("order"))
                .setVoucherId(voucherId)
                .setUserId(userId);
        save(voucherOrder);
        return Result.ok(voucherOrder.getId());
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long existingOrders = lambdaQuery()
                .eq(VoucherOrder::getVoucherId, voucherOrder.getVoucherId())
                .eq(VoucherOrder::getUserId, voucherOrder.getUserId())
                .count();
        if (existingOrders > 0) {
            log.info("Duplicate voucher order event ignored: orderId={}", voucherOrder.getId());
            return;
        }

        if (!deductStock(voucherOrder.getVoucherId())) {
            throw new IllegalStateException("Voucher stock is insufficient");
        }
        if (!save(voucherOrder)) {
            throw new IllegalStateException("Failed to persist voucher order");
        }
    }

    private boolean deductStock(Long voucherId) {
        return seckillVoucherService.update(
                new LambdaUpdateWrapper<SeckillVoucher>()
                        .eq(SeckillVoucher::getVoucherId, voucherId)
                        .gt(SeckillVoucher::getStock, 0)
                        .setSql("stock=stock-1")
        );
    }
}
