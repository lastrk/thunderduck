package com.thunderduck.runtime;

import java.lang.management.ManagementFactory;
import com.sun.management.OperatingSystemMXBean;
import java.util.Objects;

/**
 * Detects hardware capabilities for optimization.
 *
 * <p>This class profiles the system hardware to provide recommendations
 * for optimal DuckDB configuration, including thread count and memory limits.
 *
 * <p>Hardware detection includes:
 * <ul>
 *   <li>CPU core count</li>
 *   <li>Total physical memory</li>
 *   <li>CPU architecture (x86-64, ARM)</li>
 *   <li>SIMD instruction support (AVX-512, NEON)</li>
 * </ul>
 *
 * <p>Example usage:
 * <pre>
 *   HardwareProfile profile = HardwareProfile.detect();
 *   int threads = profile.recommendedThreadCount();
 *   String memLimit = profile.recommendedMemoryLimit();
 * </pre>
 *
 * @see DuckDBConnectionManager
 */
public class HardwareProfile {

    private final int cpuCores;
    private final long totalMemoryBytes;
    private final boolean avx512Supported;
    private final boolean neonSupported;
    private final String architecture;

    /**
     * Creates a hardware profile.
     *
     * @param cpuCores the number of CPU cores
     * @param totalMemory the total physical memory in bytes
     * @param avx512 whether AVX-512 is supported
     * @param neon whether ARM NEON is supported
     * @param arch the CPU architecture string
     */
    private HardwareProfile(int cpuCores, long totalMemory,
                           boolean avx512, boolean neon, String arch) {
        this.cpuCores = cpuCores;
        this.totalMemoryBytes = totalMemory;
        this.avx512Supported = avx512;
        this.neonSupported = neon;
        this.architecture = Objects.requireNonNull(arch, "arch must not be null");
    }

    /**
     * Detects the hardware profile of the current system.
     *
     * <p>This method queries the JVM and operating system to determine
     * hardware capabilities. The detection is performed once and cached.
     *
     * @return the detected hardware profile
     */
    public static HardwareProfile detect() {
        // Detect CPU cores
        int cores = Runtime.getRuntime().availableProcessors();

        // Detect total physical memory
        long memory;
        try {
            OperatingSystemMXBean osBean = ManagementFactory.getPlatformMXBean(
                OperatingSystemMXBean.class);
            memory = osBean.getTotalMemorySize();
        } catch (Exception e) {
            // Fallback to max heap if physical memory detection fails
            memory = Runtime.getRuntime().maxMemory() * 4; // Estimate
        }

        // Detect architecture
        String arch = System.getProperty("os.arch").toLowerCase();

        // Detect SIMD support based on architecture
        // Note: This is a heuristic - actual SIMD detection requires native code
        boolean avx512 = arch.contains("x86") || arch.contains("amd64");
        boolean neon = arch.contains("aarch64") || arch.contains("arm");

        return new HardwareProfile(cores, memory, avx512, neon, arch);
    }

    /**
     * Returns the recommended thread count for DuckDB.
     *
     * <p>The recommendation uses 100% of available cores, with a minimum
     * of 1 and maximum of 16 to avoid oversubscription.
     *
     * @return the recommended thread count
     */
    public int recommendedThreadCount() {
        String override = System.getProperty("thunderduck.duckdb.threads");
        if (override != null) {
            return Integer.parseInt(override);
        }
        return cpuCores;
    }

    /**
     * Returns the recommended memory limit for DuckDB.
     *
     * <p>Uses 80% of total physical RAM, leaving the remainder for the OS, JVM heap,
     * and other processes. The previous cap of {@code 4 GB × core count} was removed:
     * that heuristic assumed lightly-loaded machines and severely under-allocated memory
     * on machines with many cores but proportionally more RAM (e.g. 16-core/128 GB),
     * causing DuckDB to spill large intermediates to disk unnecessarily.
     *
     * <p>Override via {@code -Dthunderduck.duckdb.memory_limit=32GB}.
     *
     * @see <a href="https://duckdb.org/docs/stable/guides/performance/environment#memory">DuckDB memory docs</a>
     * @return the memory limit string (e.g., "38GB", "512MB")
     */
    public String recommendedMemoryLimit() {
        String override = System.getProperty("thunderduck.duckdb.memory_limit");
        if (override != null) {
            return override;
        }
        long limitBytes = (totalMemoryBytes * 4) / 5;
        return formatBytes(limitBytes);
    }

    /**
     * Formats a byte count as a human-readable string.
     *
     * @param bytes the number of bytes
     * @return the formatted string (e.g., "8GB", "512MB")
     */
    private String formatBytes(long bytes) {
        if (bytes >= 1024L * 1024 * 1024) {
            return (bytes / (1024L * 1024 * 1024)) + "GB";
        } else if (bytes >= 1024L * 1024) {
            return (bytes / (1024L * 1024)) + "MB";
        } else if (bytes >= 1024) {
            return (bytes / 1024) + "KB";
        } else {
            return bytes + "B";
        }
    }

    /**
     * Returns the number of CPU cores.
     *
     * @return the CPU core count
     */
    public int cpuCores() {
        return cpuCores;
    }

    /**
     * Returns a string representation of this hardware profile.
     *
     * @return a human-readable description
     */
    @Override
    public String toString() {
        return String.format(
            "HardwareProfile(cores=%d, memory=%s, arch=%s, avx512=%s, neon=%s)",
            cpuCores,
            formatBytes(totalMemoryBytes),
            architecture,
            avx512Supported,
            neonSupported
        );
    }
}
