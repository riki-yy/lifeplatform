package com.hmdp.benchmark;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.core.MethodParameter;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyAdvice;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

@ControllerAdvice
@Profile("seckill-bench")
@ConditionalOnProperty(name = "benchmark.stage-web-timings", havingValue = "true")
public class StageWebTimings implements WebMvcConfigurer, HandlerInterceptor, ResponseBodyAdvice<Object> {
    private static final String MVC_START = StageWebTimings.class.getName() + ".mvc";
    private static final String WRITE_START = StageWebTimings.class.getName() + ".write";
    private final BenchmarkTimings timings;

    public StageWebTimings(BenchmarkTimings timings) {
        this.timings = timings;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(this).order(10)
                .addPathPatterns("/voucher-order/seckill/*", "/voucher-order/bench/stage/*/*");
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        long start = timings.detailStart();
        if (start != 0) {
            Object filterStart = request.getAttribute(BenchmarkTimings.FILTER_START);
            if (filterStart instanceof Long) {
                timings.detail("webBeforeHandler", (Long) filterStart);
            }
            request.setAttribute(MVC_START, start);
        }
        return true;
    }

    @Override
    public boolean supports(MethodParameter returnType, Class<? extends HttpMessageConverter<?>> converterType) {
        return true;
    }

    @Override
    public Object beforeBodyWrite(Object body, MethodParameter returnType, MediaType mediaType,
                                  Class<? extends HttpMessageConverter<?>> converterType,
                                  ServerHttpRequest request, ServerHttpResponse response) {
        if (request instanceof ServletServerHttpRequest) {
            HttpServletRequest servlet = ((ServletServerHttpRequest) request).getServletRequest();
            Object start = servlet.getAttribute(MVC_START);
            if (start instanceof Long) {
                timings.detail("webHandler", (Long) start);
                servlet.setAttribute(WRITE_START, timings.detailStart());
            }
        }
        return body;
    }

    @Override
    public void postHandle(HttpServletRequest request, HttpServletResponse response, Object handler,
                           org.springframework.web.servlet.ModelAndView modelAndView) {
        Object start = request.getAttribute(WRITE_START);
        if (start instanceof Long) {
            timings.detail("webResponseWrite", (Long) start);
        }
    }
}
