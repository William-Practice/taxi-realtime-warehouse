package io.github.williampractice.taxi.udf;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SpeedBandFunctionTest {

    private final SpeedBandFunction f = new SpeedBandFunction();

    @Test
    @DisplayName("null / NaN 不抛异常，归为 unknown")
    void nullAndNaN() {
        assertEquals("unknown", f.eval(null));
        assertEquals("unknown", f.eval(Double.NaN));
    }

    @Test
    @DisplayName("边界值按左闭右开分档")
    void boundaries() {
        assertEquals("idle", f.eval(0.0));
        assertEquals("idle", f.eval(4.99));
        assertEquals("slow", f.eval(5.0));
        assertEquals("slow", f.eval(19.99));
        assertEquals("normal", f.eval(20.0));
        assertEquals("normal", f.eval(60.0));
        assertEquals("overspeed", f.eval(60.01));
        assertEquals("overspeed", f.eval(120.0));
    }

    @Test
    @DisplayName("物理上不可能的取值标 invalid，而不是丢掉整批")
    void invalidRanges() {
        assertEquals("invalid", f.eval(-1.0));
        assertEquals("invalid", f.eval(300.01));
        assertEquals("overspeed", f.eval(299.9));
    }

    @Test
    @DisplayName("同一输入多次调用结果稳定（窗口重算依赖纯函数）")
    void deterministic() {
        assertEquals(f.eval(42.0), f.eval(42.0));
        assertEquals("normal", f.eval(42.0));
    }
}
