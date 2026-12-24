package io.github.tranthanhbinh1.flagdrop.web;
import java.time.YearMonth;
import java.util.Map;
import java.time.Instant;



record Status(String snapshotId, Map<String, YearMonth> latestMonths, Instant builtAt) {}
