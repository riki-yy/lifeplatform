package com.hmdp.utils;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RedisScriptLoaderTest {
    @Test
    void preservesScriptTextShaAndReturnType() {
        assertEquivalent("seckill.lua", Long.class);
        assertEquivalent("seckill-claim.lua", List.class);
    }

    @Test
    void identifiesMissingScript() {
        String missing = "missing-test-script.lua";
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> RedisScriptLoader.preload(missing, Long.class));
        assertTrue(error.getMessage().contains(missing));
    }

    private static <T> void assertEquivalent(String path, Class<T> resultType) {
        DefaultRedisScript<T> original = new DefaultRedisScript<>();
        original.setLocation(new ClassPathResource(path));
        original.setResultType(resultType);

        DefaultRedisScript<T> preloaded = RedisScriptLoader.preload(path, resultType);
        assertEquals(original.getScriptAsString(), preloaded.getScriptAsString());
        assertEquals(original.getSha1(), preloaded.getSha1());
        assertEquals(original.getResultType(), preloaded.getResultType());
    }
}
