package com.hmdp.controller;

import com.hmdp.benchmark.SeckillBenchmark;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.UserHolder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.annotation.Resource;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 虎哥
 */
@RestController
@RequestMapping("/voucher-order")
public class VoucherOrderController {

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Autowired(required = false)
    private SeckillBenchmark benchmark;

    @PostMapping("seckill/{id}")
    public Result seckillVoucher(@PathVariable("id") Long voucherId,
                                 @RequestHeader(value = "X-Benchmark-User", required = false) String benchmarkUser) {
        if (benchmark != null) {
            benchmark.bindUser(voucherId, benchmarkUser);
            return voucherOrderService.seckillVoucher(voucherId);
        }

        //这一坨用于压测
        // 🔥 直接用这行：生成 1 ~ 1000 之间的随机 userId
        long userId = (long) (Math.random() * 1000) + 1;
        UserDTO userDTO = new UserDTO();
        userDTO.setUserDTO(userId, "hh", "hhh");
        // 放入 ThreadLocal
        UserHolder.saveUser(userDTO);

        return voucherOrderService.seckillVoucher(voucherId);
    }
}
