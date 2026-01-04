# StreamFlow Architecture

This document describes the internal architecture and design decisions of StreamFlow.

## Overview

StreamFlow follows a **dataflow programming model** where events flow through a directed acyclic graph (DAG) of operators. Each operator transforms, filters, or aggregates events independently.

```
Source → Operator₁ → Operator₂ → ... → Operatorₙ → Sink
```

## Core Components

### 1. Event (`pkg/event`)

**Purpose**: Immutable data container

```go
type Event struct {
    Key       string                 // Routing/partitioning
    Value     map[string]interface{} // Payload
    Timestamp int64                  // Event time (not processing time)
    Metadata  map[string]string      // Tags, tracing, etc.
}
```

**Design Decisions**:
- **Map-based value**: Flexible schema (vs. protobuf for typed)
- **Event time**: Enables correct windowing with out-of-order events
- **Clone method**: Safe concurrent access without locks

### 2. Operators (`pkg/operator`)

**Purpose**: Event transformations

#### Stateless Operators

- **Map**: 1-to-1 transformation
- **Filter**: 0-or-1 output (predicate)
- **FlatMap**: 1-to-N expansion

**Execution Model**:
```go
func (m *MapOperator) Process(in <-chan *Event, out chan<- *Event) {
    for evt := range in {
        result := m.fn(evt)
        out <- result
    }
    close(out)
}
```

- **Pull-based**: Operators pull from input channel
- **Backpressure**: Blocked send = automatic backpressure
- **Closure on completion**: `close(out)` signals downstream

#### Stateful Operators

- **Reduce**: Accumulates state across events
- **Deduplicate**: Tracks seen keys
- **Aggregate**: Windowed aggregations

**State Management**:
- External state store (BoltDB or in-memory)
- Periodic checkpoints for fault tolerance
- State keyed by operator instance

### 3. Windowing (`pkg/window`)

**Purpose**: Chunk infinite streams into finite windows

#### Window Assigner

```go
type WindowAssigner interface {
    AssignWindows(eventTime int64) []*Window
}
```

**Implementations**:

1. **Tumbling**: Fixed, non-overlapping
   ```
   Window(t) = [floor(t/size) * size, floor(t/size) * size + size)
   ```

2. **Sliding**: Fixed size, overlapping
   ```
   Windows(t) = all windows [start, start+size) where start ≤ t < start+size
   ```

3. **Session**: Gap-based, variable size
   ```
   Merge windows if gap < threshold
   ```

#### Watermarks (Future Work)

**Problem**: How do we know when a window is complete if events arrive out-of-order?

**Solution**: Watermarks
```
Watermark(t) = max event time seen - max allowed delay
Process window W when Watermark(t) ≥ W.end
```

### 4. State Store (`pkg/state`)

**Purpose**: Fault-tolerant state persistence

#### Interface

```go
type StateStore interface {
    Get(key string) (interface{}, error)
    Put(key string, value interface{}) error
    Delete(key string) error
    Checkpoint() error
    Restore() error
}
```

#### Implementations

1. **MemoryStore**: Fast, not durable
   - Use for: Development, testing
   - Lookup: O(1) hash map

2. **BoltDBStore**: ACID, persistent
   - Use for: Production stateful operators
   - Checkpoint: Sync to disk
   - Recovery: Automatic on restart

**Tradeoff**: Speed vs. durability

### 5. Checkpointing (`pkg/checkpoint`)

**Purpose**: Enable exactly-once semantics

#### Mechanism

```
1. Coordinator triggers checkpoint every N seconds
2. Pause event processing
3. All operators flush state to StateStore
4. StateStore.Checkpoint() syncs to disk
5. Record checkpoint ID and offsets
6. Resume processing
```

#### Recovery

```
1. Detect failure (process crash)
2. Restore state from last checkpoint
3. Replay events from checkpoint offset
4. Resume normal processing
```

**Exactly-Once**: `Checkpoint + Replay = No duplicates or losses`

### 6. Execution Engine (`pkg/stream` + `pkg/executor`)

**Purpose**: Orchestrate pipeline execution

#### Single-Threaded Pipeline

```go
channels := make([]chan *Event, numOperators+1)
go source.Start(channels[0])
for i, op := range operators {
    go op.Process(channels[i], channels[i+1])
}
// Consume from last channel
```

**Characteristics**:
- Simple, low overhead
- Order-preserving
- Max throughput ≈ 50-100K events/sec

#### Parallel Execution

```go
executor.ExecuteParallel(operator, in, out)
```

**Strategy**: Hash-based partitioning
```
partition(event) = hash(event.Key) % numWorkers
```

**Guarantees**:
- ✅ Same key → same worker (order preserved per key)
- ✅ Different keys → parallel processing
- ❌ Global ordering NOT preserved

**Throughput**: 150K+ events/sec with 4 workers

### 7. Backpressure (`pkg/backpressure`)

**Purpose**: Prevent fast producer from overwhelming slow consumer

#### Token Bucket Algorithm

```
Bucket capacity = burstSize
Refill rate = maxRate events/sec

Allow event if:
    tokens available → consume 1 token
    no tokens → block until refill
```

**Result**: Smooth traffic, bounded memory usage

#### Propagation

```
Slow Sink → blocks channel → blocks Operator → blocks Source
```

Go channels provide automatic backpressure!

### 8. Metrics (`pkg/metrics`)

**Purpose**: Observability with Prometheus

**Exposed Metrics**:
- `streamflow_events_processed_total{operator}`: Counter
- `streamflow_processing_latency_seconds{operator}`: Histogram
- `streamflow_window_size{window_id}`: Gauge
- `streamflow_pipeline_throughput_total`: Counter

**Scrape endpoint**: `http://localhost:9090/metrics`

## Data Flow Example

```go
stream.NewStream(source).
    Filter(fn1).
    Map(fn2).
    Window(spec).
    Aggregate(fn3).
    Sink(sink)
```

**Execution**:

```
Source ─────> [ch1] ────> Filter ────> [ch2] ────> Map ────> [ch3] ────>
                                                                         
                                              ┌─────────────────┐        
                                              │  WindowedStream │        
                                              │  - Groups by    │        
                                              │    window_start │        
                                              │  - Triggers on  │        
                                              │    timeout      │        
                                              └────────┬────────┘        
                                                       │                 
                                                       v                 
                                              [result ch] ────> Sink
```

## Design Principles

### 1. Simplicity Over Features

**Tradeoff**: Limited operators vs. easy to understand
- ✅ Map, Filter, FlatMap, Aggregate
- ❌ Complex joins, multi-stream operations

**Rationale**: Educational project, not production system

### 2. Pull-Based Processing

**Alternative**: Push-based (callback hell)

```go
// Pull (chosen)
for evt := range in {
    process(evt)
    out <- result
}

// Push (rejected)
source.OnEvent(func(evt) {
    process(evt)
    sink.Accept(result)
})
```

**Rationale**: Go channels = natural backpressure

### 3. Go Channels for Concurrency

**Alternative**: Thread pools with queues

**Benefits**:
- Built-in backpressure
- Simple mental model
- No explicit locks

**Drawbacks**:
- Overhead per channel (~few KB)
- No priority queues

### 4. External State Store

**Alternative**: Embedded state in operators

**Benefits**:
- Pluggable backends (memory, BoltDB, Redis)
- Independent scaling
- Easier testing

### 5. Event Time vs. Processing Time

**Event Time** (chosen): Timestamp on event
- Correct results for out-of-order events
- Requires watermarks (future work)

**Processing Time** (rejected): Time when event processed
- Simple, no watermarks
- Wrong results if events delayed

## Performance Optimizations

### 1. Buffered Channels

```go
ch := make(chan *Event, 100) // vs. make(chan *Event)
```

**Impact**: 2-3x throughput improvement

### 2. Zero-Copy Event Passing

- Pass pointers, not values
- Clone only when needed

### 3. Batch Checkpoints

- Checkpoint every 10s, not every event
- Tradeoff: Recovery replays ≤10s of events

### 4. Hash-Based Partitioning

```go
partition := hash(key) % numWorkers
```

- Simple, deterministic
- Better: Consistent hashing (future work)

## Scalability Limits

### Current (Single Machine)

- **Throughput**: 150-200K events/sec
- **State size**: Limited by RAM/disk
- **Windows**: In-memory only

### Future (Distributed)

**Challenges**:
1. State partitioning across machines
2. Network communication overhead
3. Failure detection and recovery
4. Cluster coordination (Raft/ZooKeeper)

**Potential Architecture**:
```
Load Balancer → [Worker 1, Worker 2, ..., Worker N]
                      ↓          ↓              ↓
                [State Store Shards]
```

## Testing Strategy

### Unit Tests (`tests/`)

- Each operator in isolation
- Window assignment logic
- State store implementations

### Integration Tests

- End-to-end pipelines
- Checkpoint/recovery
- Backpressure behavior

### Benchmarks (`benchmarks/`)

- Raw throughput
- Latency distribution
- Memory usage

### Chaos Testing (Future)

- Random process kills
- Network partitions
- Disk failures

## Lessons Learned

1. **Channels are powerful**: Automatic backpressure is elegant
2. **Windowing is hard**: Edge cases with late events
3. **State makes everything complex**: Testing, debugging, scaling
4. **Metrics are essential**: Can't optimize what you can't measure
5. **Documentation matters**: Stream processing has steep learning curve

## References

- **"Streaming Systems" by Tyler Akidau**: Windowing and watermarks
- **Apache Flink**: Stateful stream processing
- **Kafka Streams**: Lightweight stream processing
- **Go Blog: Pipelines**: Channel-based patterns

---

**Last Updated**: January 2026

