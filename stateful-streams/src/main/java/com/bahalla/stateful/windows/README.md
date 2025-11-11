# 🪟 Window Strategies Quick Reference Card

## At a Glance

```
TUMBLING       HOPPING         SLIDING          SESSION
[----][----]   [------]        Per-record       Activity-based
               [------]         windows          [---]  [-----]
               [------]                          burst  burst

Fixed, No      Fixed, Yes      Record-based     Dynamic
Overlap        Overlap         Overlap          Merging
```

## Code Snippets

### Tumbling Window
```java
.windowedBy(TimeWindows
    .ofSizeWithNoGrace(Duration.ofMinutes(5))
    .grace(Duration.ofMinutes(2)))
.count()
.suppress(Suppressed.untilWindowCloses(
    Suppressed.BufferConfig.unbounded().shutDownWhenFull()));
```

### Hopping Window
```java
.windowedBy(TimeWindows
    .ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofMinutes(1))
    .advanceBy(Duration.ofMinutes(2)))
.aggregate(...)
.suppress(Suppressed.untilWindowCloses(...));
```

### Sliding Window
```java
.windowedBy(SlidingWindows
    .ofTimeDifferenceAndGrace(
        Duration.ofMinutes(3),
        Duration.ofMinutes(1)))
.count()
.suppress(Suppressed.untilWindowCloses(...));
```

### Session Window
```java
.windowedBy(SessionWindows
    .ofInactivityGapAndGrace(
        Duration.ofMinutes(5),
        Duration.ofMinutes(2)))
.count()
.suppress(Suppressed.untilWindowCloses(...));
```

## Decision Tree

```
Start: What do you need?

├─ Periodic batches (every N minutes)?
│  └─ Use TUMBLING WINDOWS
│
├─ Moving average (smooth trends)?
│  └─ Use HOPPING WINDOWS
│
├─ Find correlated events (within X time)?
│  └─ Use SLIDING WINDOWS
│
└─ Track user sessions (activity bursts)?
   └─ Use SESSION WINDOWS
```

## Grace Period Rules

```
Short Grace (< 1 min)    →  Fast results, may miss late data
Medium Grace (1-5 min)   →  Balanced (recommended)
Long Grace (> 5 min)     →  Complete results, slower output
```

## Suppression Options

```java
// Option 1: Unlimited buffer (most accurate)
.suppress(Suppressed.untilWindowCloses(
    Suppressed.BufferConfig.unbounded().shutDownWhenFull()));

// Option 2: Bounded buffer (memory-safe)
.suppress(Suppressed.untilWindowCloses(
    Suppressed.BufferConfig.maxRecords(1000).emitEarlyWhenFull()));

// Option 3: Time-based (timely results)
.suppress(Suppressed.untilTimeLimit(
    Duration.ofSeconds(30),
    Suppressed.BufferConfig.unbounded()));
```

## Memory Considerations

| Window Type | Memory Usage | Reason |
|-------------|--------------|---------|
| Tumbling    | Low          | 1 window per event |
| Hopping     | Medium       | N windows per event |
| Sliding     | High         | Many windows per event |
| Session     | Medium       | Variable, merges sessions |

## Performance Tips

✅ **Use suppression** to reduce downstream traffic
✅ **Choose appropriate grace period** (balance completeness vs latency)
✅ **Limit buffer size** for high-volume streams
✅ **Monitor state store size** regularly

❌ **Don't use very small windows** (<1 sec) without good reason
❌ **Don't set unlimited buffers** in production without monitoring
❌ **Don't ignore late data** - understand your data latency

---
