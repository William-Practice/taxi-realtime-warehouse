package io.github.williampractice.taxi.udf;

import org.apache.flink.table.functions.ScalarFunction;

/**
 * 按车速把一条 GPS 记录分档，用于 ADS 的分档计数列。
 *
 * <p>分档口径（km/h）：
 * <ul>
 *   <li>{@code idle}      &lt; 5</li>
 *   <li>{@code slow}      5 – &lt;20</li>
 *   <li>{@code normal}    20 – 60</li>
 *   <li>{@code overspeed} &gt; 60</li>
 * </ul>
 * null / NaN / 超出 [0, 300] 的取值返回 unknown / invalid —— 真实 GPS 数据里
 * 这两种情况都会出现，直接抛异常会让整个窗口失败。
 */
public class SpeedBandFunction extends ScalarFunction {

    public String eval(Double speed) {
        if (speed == null || Double.isNaN(speed)) {
            return "unknown";
        }
        if (speed < 0 || speed > 300) {
            return "invalid";
        }
        if (speed < 5) {
            return "idle";
        }
        if (speed < 20) {
            return "slow";
        }
        if (speed <= 60) {
            return "normal";
        }
        return "overspeed";
    }
}
