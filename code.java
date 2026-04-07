package com.trading.group3demo.marketdata;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class MarketDataPoller {

    private static final Logger log = LoggerFactory.getLogger(MarketDataPoller.class);
    private static final Path CSV_PATH = Path.of("data", "marketdata.csv");

    private final MarketDataStore store;
    private final SimpMessagingTemplate messaging;

    private final AtomicLong marketUpdatesCount = new AtomicLong(0);
    private volatile Instant lastMarketUpdateTime;
    private volatile long lastModified = 0L;

    public MarketDataPoller(MarketDataStore store, SimpMessagingTemplate messaging) {
        this.store = store;
        this.messaging = messaging;
        ensureFileExists();
    }

    private void ensureFileExists() {
        try {
            if (!Files.exists(CSV_PATH)) {
                Files.createDirectories(CSV_PATH.getParent());
                Files.writeString(CSV_PATH, """
                        symbol,bid,ask,last,close
                        AAPL,174.50,174.55,174.52,174.00
                        GOOGL,139.80,139.90,139.85,139.50
                        MSFT,379.20,379.30,379.25,378.80
                        AMZN,177.10,177.20,177.15,176.90
                        NVDA,878.00,878.50,878.25,877.50
                        """);
            }
        } catch (IOException e) {
            log.warn("Could not create marketdata.csv: {}", e.getMessage());
        }
    }

    @Scheduled(fixedRate = 5000)
    public void poll() {
        if (!Files.exists(CSV_PATH)) return;

        try {
            // File-level delta guard — skip full parse if file is unchanged
            long mtime = Files.getLastModifiedTime(CSV_PATH).toMillis();
            if (mtime == lastModified) return;
            lastModified = mtime;

            List<String> lines = Files.readAllLines(CSV_PATH);

            for (int i = 1; i < lines.size(); i++) {
                String line = lines.get(i).trim();
                if (line.isEmpty()) continue;

                String[] p = line.split(",");
                if (p.length < 5) continue;

                String symbol = p[0].trim();
                BigDecimal bid   = parse(p[1]);
                BigDecimal ask   = parse(p[2]);
                BigDecimal last  = parse(p[3]);
                BigDecimal close = parse(p[4]);

                if (bid == null || ask == null || last == null || close == null) continue;

                // Row-level delta guard — all four price fields must be compared
                MarketDataSnapshot prev = store.get(symbol);
                if (prev != null
                        && prev.bid().compareTo(bid)     == 0
                        && prev.ask().compareTo(ask)     == 0
                        && prev.last().compareTo(last)   == 0
                        && prev.close().compareTo(close) == 0) continue;

                Instant ts = Instant.now();
                MarketDataSnapshot snap = new MarketDataSnapshot(symbol, bid, ask, last, close, ts);
                store.put(symbol, snap);

                marketUpdatesCount.incrementAndGet();
                lastMarketUpdateTime = ts;

                log.info("MarketDataUpdated symbol={} last={} ts={}", symbol, last, ts);
                messaging.convertAndSend(
                        "/topic/marketdata",
                        new MarketPayload(symbol, bid, ask, last, close, ts.toString())
                );
            }

        } catch (IOException e) {
            log.warn("MarketData poll failed: {}", e.getMessage());
        }
    }

    private static BigDecimal parse(String s) {
        try {
            return new BigDecimal(s.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public long getMarketUpdatesCount()  { return marketUpdatesCount.get(); }
    public Instant getLastMarketUpdateTime() { return lastMarketUpdateTime; }

    public record MarketPayload(
            String symbol,
            BigDecimal bid,
            BigDecimal ask,
            BigDecimal last,
            BigDecimal close,
            String eventTime
    ) {}
}