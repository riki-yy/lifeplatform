package com.hmdp.utils;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.util.StreamUtils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

public final class RedisScriptLoader {
    private RedisScriptLoader() {
    }

    public static <T> DefaultRedisScript<T> preload(String classpathLocation, Class<T> resultType) {
        DefaultRedisScript<T> script = new DefaultRedisScript<>();
        try (InputStream input = new ClassPathResource(classpathLocation).getInputStream()) {
            script.setScriptText(StreamUtils.copyToString(input, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot preload Redis script: " + classpathLocation, e);
        }
        script.setResultType(resultType);
        script.getSha1();
        return script;
    }
}
