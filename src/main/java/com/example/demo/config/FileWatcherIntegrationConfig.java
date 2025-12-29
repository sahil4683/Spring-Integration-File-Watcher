package com.example.demo.config;

import com.example.demo.ProcessFileData;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.dsl.IntegrationFlows;
import org.springframework.integration.dsl.Pollers;
import org.springframework.integration.file.dsl.Files;
import org.springframework.integration.file.filters.AcceptOnceFileListFilter;
import org.springframework.integration.file.filters.CompositeFileListFilter;
import org.springframework.integration.file.filters.LastModifiedFileListFilter;
import org.springframework.integration.file.filters.RegexPatternFileListFilter;

import java.io.File;

@Configuration
public class FileWatcherIntegrationConfig {

    @Autowired
    private ProcessFileData processFileData;

    @Value("${file.watch.input-dir}")
    private String inputDir;

    @Value("${file.watch.poll-delay-ms}")
    private long pollDelayMs;

    @Value("${file.watch.max-files-per-poll}")
    private int maxFilesPerPoll;

    @Value("${file.watch.stable-time-ms}")
    private long stableTimeMs;

    @Value("${file.watch.processing-sleep-ms}")
    private long processingSleepMs;

    @Value("${file.watch.ignore-regex}")
    private String ignoreRegex;

    @Bean
    public IntegrationFlow fileInboundFlow() {
        File watchDirectory = new File(inputDir);
        System.out.println("========================================");
        System.out.println("File Watcher Configuration:");
        System.out.println("Input Directory: " + watchDirectory.getAbsolutePath());
        System.out.println("Directory exists: " + watchDirectory.exists());
        System.out.println("Poll delay: " + pollDelayMs + "ms");
        System.out.println("Stable time: " + stableTimeMs + "ms");
        System.out.println("Processing sleep: " + processingSleepMs + "ms");
        System.out.println("========================================");
        
        return IntegrationFlows
                .from(
                        Files.inboundAdapter(watchDirectory)
                                .autoCreateDirectory(true)
                                .filter(compositeFileFilter()),
                        e -> e.poller(
                                Pollers.fixedDelay(pollDelayMs)
                                        .maxMessagesPerPoll(maxFilesPerPoll)
                        )
                )
                .handle(File.class, (file, headers) -> {
                    System.out.println("========================================");
                    System.out.println(">>> File picked up: " + file.getName());
                    System.out.println(">>> File path: " + file.getAbsolutePath());
                    System.out.println(">>> File size: " + file.length() + " bytes");
                    System.out.println(">>> Last modified: " + new java.util.Date(file.lastModified()));
                    System.out.println(">>> Time picked up: " + new java.util.Date());
                    System.out.println("========================================");
                    try {
                        // sleep 2 seconds before processing
                        System.out.println(">>> Waiting " + processingSleepMs + "ms before processing...");
                        Thread.sleep(processingSleepMs);
                        processFileData.onRecived(file);
                        System.out.println(">>> File processed successfully: " + file.getName());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return null;
                })
                .wireTap(flow -> flow.handle(m -> {
                    // Log directory contents on each poll
                    File[] files = watchDirectory.listFiles();
                    if (files != null && files.length > 0) {
                        long now = System.currentTimeMillis();
                        System.out.println(">>> Directory scan: " + files.length + " files found");
                        for (File f : files) {
                            long ageSeconds = (now - f.lastModified()) / 1000;
                            boolean isStable = ageSeconds >= (stableTimeMs / 1000);
                            System.out.println("  - " + f.getName() + " (age: " + ageSeconds + "s, stable: " + isStable + ")");
                        }
                    } else {
                        System.out.println(">>> Directory scan: no files found");
                    }
                }))
                .get();
    }


    /**
     * Composite filter:
     *  - Ignore .temp/.TMP/.TEMP
     *  - Ensure file is stable (fully copied)
     *  - Process only once
     */
    @Bean
    public CompositeFileListFilter<File> compositeFileFilter() {
        CompositeFileListFilter<File> filter = new CompositeFileListFilter<>();
        
        // First: Ignore temp extensions using regex
        filter.addFilter(new RegexPatternFileListFilter(ignoreRegex));
        
        // Second: Wait until file is not modified for specified time (ensures file is fully copied)
        // File must remain unchanged for stableTimeMs milliseconds before being picked up
        filter.addFilter(new LastModifiedFileListFilter(stableTimeMs));
        
        // Third: Prevent reprocessing - uses in-memory metadata store that resets on app restart
        // IMPORTANT: This filter remembers files it has seen. If files were already in the directory
        // when the app started, they won't be picked up. Restart the app to reset this filter.
        filter.addFilter(new AcceptOnceFileListFilter<>());
        
        System.out.println(">>> File filter configured - files must be stable for " + stableTimeMs + "ms");
        System.out.println(">>> Note: Existing files in directory may not be picked up until app restart");
        
        return filter;
    }
}

