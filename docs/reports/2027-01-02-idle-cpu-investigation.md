# Idle CPU investigation — stopped-container evidence

Current status: the corrected images were built and exercised in a controlled run. A 341.8-second full-VM-capacity idle window (49 samples) passed the proposed CPU/memory targets; final reconciliation reached Kafka/UI/S3 offset 251769. All services are now stopped with fresh savepoints preserved. The initial startup exceeded the CPU guard and was stopped; a sequential CPU-capped startup succeeded. See the controlled-run outcome at the end for scope and remaining limits.

Initial investigation status, before the authorized follow-up below: no application/dependency/configuration fixes were applied.

## Why this investigation was needed

The preceding acceptance log recorded 105.28% CPU for the Flink TaskManager, 102.78% for the payment mirror, and 125.96% for the UI history projector after the market and reservation generators were stopped. Docker CPU percentages use approximately 100% for one logical CPU. Those samples establish excess CPU while generators were stopped, but do not by themselves prove that every queue, timer, replay or background task was idle throughout the sample. See [the shutdown record](2027-01-02-first-cut-acceptance.md#user-requested-shutdown-after-idle-cpu-observation).

The user's instruction was to investigate without starting containers, document the evidence, and propose a solution before implementation. This investigation reads existing logs, repository sources, and the dependencies copied out of stopped containers. An offline probe runs for two 30 ms consumer windows and deterministic producer calculations on the host; it opens no network connection and starts no Kafka, JVM or container.

Existing uncommitted acceptance work is preserved. The probe under /tmp is an investigation artifact, not a production change.

## Investigation log: establish what actually ran

First check that the services remain stopped. Exit 137 accompanied by OOMKilled=false is consistent with the earlier explicit forced shutdown; it is not evidence that Docker killed these containers for exceeding memory.

### 2027-01-02T09:18:46.925622+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```

### 2027-01-02T09:18:46.948712+00:00

```sh
docker inspect --format '{{.Name}} status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} finished={{.State.FinishedAt}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-payment-replay-mirror-1 pms-engine-application-price-history-projector-1
```

```text
/pms-engine-application-flink-taskmanager-1 status=exited exit=143 oom=false finished=2027-01-02T09:03:27.857053375Z
/pms-engine-application-payment-replay-mirror-1 status=exited exit=137 oom=false finished=2027-01-02T09:03:27.875848083Z
/pms-engine-application-price-history-projector-1 status=exited exit=137 oom=false finished=2027-01-02T09:03:27.872743333Z
exit_code=0
```

### Inspect the installed dependencies, rather than assuming a source pin matches the image

`docker cp` reads the stopped containers; it does not execute code in them. The destination evidence copies were originally collected earlier in this investigation. The following commands refresh a dedicated snapshot for the recorded evidence.

### 2027-01-02T09:18:47.009985+00:00

```sh
docker cp pms-engine-application-payment-replay-mirror-1:/app/.venv/lib/python3.11/site-packages/kafka /tmp/pms-idle-cpu-recorded/mirror-kafka
```

```text

exit_code=0
```

### 2027-01-02T09:18:47.094664+00:00

```sh
docker cp pms-engine-application-price-history-projector-1:/usr/local/lib/python3.12/site-packages/kafka /tmp/pms-idle-cpu-recorded/projector-kafka
```

```text

exit_code=0
```

### 2027-01-02T09:18:47.139228+00:00

```sh
docker cp pms-engine-application-flink-taskmanager-1:/app/.venv/lib/python3.11/site-packages/kafka /tmp/pms-idle-cpu-recorded/flink-kafka
```

```text

exit_code=0
```

### 2027-01-02T09:18:47.161813+00:00

```sh
python3 -c 'from pathlib import Path
import hashlib
root=Path('"'"'/tmp/pms-idle-cpu-recorded'"'"')
for name in ('"'"'mirror'"'"','"'"'flink'"'"','"'"'projector'"'"'):
 p=root/(name+'"'"'-kafka'"'"')
 print(name, (p/'"'"'version.py'"'"').read_text().strip())
 for relative in ('"'"'producer/record_accumulator.py'"'"','"'"'producer/sender.py'"'"','"'"'consumer/group.py'"'"'):
  print(relative, hashlib.sha256((p/relative).read_bytes()).hexdigest())'
```

```text
mirror __version__ = '2.2.3'
producer/record_accumulator.py 6bf99d4804f197eddd553dab545875813c00bf4c14ccd6c6c155d2730589e401
producer/sender.py d84780ddcee9a3cf45d812d33e37b1f3e3052b3ac275b5c03ef1c70dad1239e7
consumer/group.py 26fa1a97849d3a78b0797794861611fc7c435099a652229fe16ac8fedb897c24
flink __version__ = '2.2.3'
producer/record_accumulator.py 6bf99d4804f197eddd553dab545875813c00bf4c14ccd6c6c155d2730589e401
producer/sender.py d84780ddcee9a3cf45d812d33e37b1f3e3052b3ac275b5c03ef1c70dad1239e7
consumer/group.py 26fa1a97849d3a78b0797794861611fc7c435099a652229fe16ac8fedb897c24
projector __version__ = '2.2.15'
producer/record_accumulator.py c4d9073829a06a7c437dadd6fd8de204b4f845a00e662d0b8b1fa6533b29d9a4
producer/sender.py f3e4cb4f0eaf40eec085e5920cf237ddc41d58cc930f18b593ea645ee51bf64d
consumer/group.py d7fe2a112ef1dd7c801e355b159fc4d22940a2e7b269e1e21a936082060b1a24
exit_code=0
```

The mirror and Flink Python workers contain kafka-python 2.2.3; the projector contains 2.2.15. Repository pins agree with that observation: `infra/history/Dockerfile` supplies the mirror runtime, `infra/flink/Dockerfile` installs the Flink producer dependency, and the application requirements supply the projector. The Flink sink patch creates a KafkaProducer inside the Python worker, so a Python client defect can appear as TaskManager CPU even when the Java price-calculation operators have no new input.

### 2027-01-02T09:18:47.168999+00:00

```sh
rg -n 'next_batch_expiry|next_expiry|reset.*expiry' /tmp/pms-idle-cpu-recorded/mirror-kafka/producer/record_accumulator.py /tmp/pms-idle-cpu-recorded/mirror-kafka/producer/sender.py /tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py /tmp/pms-idle-cpu-recorded/projector-kafka/producer/sender.py
```

```text
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/sender.py:94:                    self._accumulator.maybe_update_next_batch_expiry_time(batch)
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/sender.py:212:        self._accumulator.reset_next_batch_expiry_time()
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/sender.py:252:                              self._accumulator.next_expiry_time_ms - now * 1000)
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/sender.py:94:                    self._accumulator.maybe_update_next_batch_expiry_time(batch)
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/sender.py:251:                              self._accumulator.next_expiry_time_ms - now * 1000)
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:241:        self._next_batch_expiry_time_ms = float('inf')
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:251:    def next_expiry_time_ms(self):
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:252:        return self._next_batch_expiry_time_ms
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:331:    def reset_next_batch_expiry_time(self):
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:332:        self._next_batch_expiry_time_ms = float('inf')
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:334:    def maybe_update_next_batch_expiry_time(self, batch):
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:335:        self._next_batch_expiry_time_ms = min(self._next_batch_expiry_time_ms, batch.created * 1000 + self.delivery_timeout_ms)
/tmp/pms-idle-cpu-recorded/projector-kafka/producer/record_accumulator.py:353:                        self.maybe_update_next_batch_expiry_time(batch)
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/record_accumulator.py:241:        self._next_batch_expiry_time_ms = float('inf')
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/record_accumulator.py:251:    def next_expiry_time_ms(self):
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/record_accumulator.py:252:        return self._next_batch_expiry_time_ms
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/record_accumulator.py:331:    def maybe_update_next_batch_expiry_time(self, batch):
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/record_accumulator.py:332:        self._next_batch_expiry_time_ms = min(self._next_batch_expiry_time_ms, batch.created * 1000 + self.delivery_timeout_ms)
/tmp/pms-idle-cpu-recorded/mirror-kafka/producer/record_accumulator.py:350:                        self.maybe_update_next_batch_expiry_time(batch)
exit_code=0
```

## Finding 1: a concrete producer busy-loop defect is present

In 2.2.3, the accumulator initializes its next expiry to infinity and subsequently only decreases it with `min(previous, batch.created * 1000 + delivery_timeout_ms)`. The sender never resets it before recalculating the earliest pending expiry. Once a tracked batch deadline passes (120 seconds by default), the value can remain in the past even after that batch has been acknowledged and removed.

The sender calculates the minimum of its availability delay, connection delay and expiry-minus-now, clamps negative values to zero, and calls the network poll with that zero timeout. Its background loop can therefore repeatedly check immediately instead of blocking for work. A main-thread `consumer.poll(timeout_ms=1000)` does not prevent this separate producer thread from spinning.

The installed 2.2.15 producer contains `reset_next_batch_expiry_time()` and calls it before scanning pending and in-flight batches. The official [2.2.5 release notes](https://kafka-python.readthedocs.io/en/2.2.15/changelog.html#id24) describe the matching fix, “Fix producer busy loop with no pending batches” (#2616). This is a match between installed code, mechanism and upstream history, rather than an assumption that all idle CPU comes from a missing sleep.

The defect is confirmed in the installed dependency and reproduced offline below. Attribution of the original ~103% mirror CPU and ~105% TaskManager CPU remains a strong, unprofiled explanation: no per-thread stacks were captured before shutdown, so it is not proven that this explains all of either container's CPU.

## Finding 2: the projector needs a separate diagnosis

The projector only consumes Kafka and writes PostgreSQL. It creates no KafkaProducer, so the producer expiry defect cannot explain its own CPU. Its main loop calls `poll(timeout_ms=1000, max_records=250)` and immediately continues on an empty result. It does not query PostgreSQL on that empty path. Its `consumer_timeout_ms=1000` controls iteration, rather than imposing a separate wait on explicit poll calls.

Inside kafka-python 2.2.15, Consumer.poll repeatedly calls _poll_once until its window expires. _poll_once caps the network wait with the coordinator's next-heartbeat deadline. If that internal deadline remains zero while the heartbeat/coordinator cannot advance, one application poll can internally perform many zero-wait iterations. An application-level sleep after poll returns would not eliminate the busy work inside that poll.

Both consumers disable auto commit; an expired auto-commit timer is therefore not the explanation here. The mirror uses explicit partition assignment, and the coordinator returns an infinite heartbeat delay while unjoined; the projector's group-heartbeat hypothesis must not be copied indiscriminately to the mirror.

The bounded probe below forces a zero heartbeat deadline to demonstrate the possible consumer path. It does NOT establish that the real projector was in that state. Other candidates include repeated socket readiness or coordinator/connection recovery. Its precise hot thread/function remains unconfirmed without a future controlled runtime sample.

### Bounded offline reproduction

The probe parses methods from the copied installed dependencies using Python's AST. It executes only selected accumulator, sender timeout, Timer and consumer-poll methods; Kafka constructors, network clients, producer threads and service startup are never invoked. For the consumer branch, coordinator/fetcher/network objects are mocks. A second branch simulates a healthy blocking wait as a control.

Two early harness runs failed locally (the first selected run_once instead of _send_producer_data; the second retained a class base requiring six). They did not start services or change project code. The final script selects the actual timeout method and removes inheritance while retaining the selected method bodies. These are harness corrections, not application fixes.

```python
"""Bounded, network-free probes using AST-extracted installed library methods."""
import ast
import logging
import time
from pathlib import Path
from types import SimpleNamespace

ROOT = Path('/tmp/pms-idle-cpu-recorded')

def selected_class(path, name, methods=None):
    tree = ast.parse(path.read_text())
    node = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == name)
    node.bases = []
    if methods is not None:
        node.body = [n for n in node.body if isinstance(n, ast.FunctionDef) and n.name in methods]
    module = ast.fix_missing_locations(ast.Module(body=[node], type_ignores=[]))
    namespace = {'time': time, 'log': logging.getLogger('offline'), 'KafkaTimeoutError': TimeoutError}
    exec(compile(module, str(path), 'exec'), namespace)
    return namespace[name]

print('PRODUCER: same expired/empty state, installed code; no Kafka connection')
for label in ('mirror', 'flink', 'projector'):
    root = ROOT / (label + '-kafka')
    cls = selected_class(root/'producer/record_accumulator.py', 'RecordAccumulator',
                         {'delivery_timeout_ms', 'next_expiry_time_ms',
                          'maybe_update_next_batch_expiry_time', 'reset_next_batch_expiry_time', 'expired_batches'})
    acc = cls.__new__(cls)
    acc.config = {'delivery_timeout_ms': 120000}
    acc._batches = {}
    acc._next_batch_expiry_time_ms = float('inf')
    acc.maybe_update_next_batch_expiry_time(SimpleNamespace(created=1000))
    sender_tree = ast.parse((root/'producer/sender.py').read_text())
    sender = next(n for n in sender_tree.body if isinstance(n, ast.ClassDef) and n.name == 'Sender')
    run = next(n for n in sender.body if isinstance(n, ast.FunctionDef) and n.name == '_send_producer_data')
    resets = [n for n in run.body if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call)
              and isinstance(n.value.func, ast.Attribute) and n.value.func.attr == 'reset_next_batch_expiry_time']
    for _ in resets:
        acc.reset_next_batch_expiry_time()
    expired = acc.expired_batches(now=1121)
    assignment_index = next(i for i, n in enumerate(run.body) if isinstance(n, ast.Assign)
                            and any(isinstance(t, ast.Name) and t.id == 'poll_timeout_ms' for t in n.targets))
    statements = run.body[assignment_index:assignment_index+2]
    env = {'self': SimpleNamespace(_accumulator=acc), 'next_ready_check_delay': float('inf'),
           'not_ready_timeout_ms': float('inf'), 'now': 1121}
    exec(compile(ast.fix_missing_locations(ast.Module(body=statements, type_ignores=[])), str(root/'producer/sender.py'), 'exec'), env)
    print(f'{label}: resets_per_cycle={len(resets)}, queued_batches=0, expired_batches={expired}, next_expiry_ms={acc.next_expiry_time_ms}, sender_poll_timeout_ms={env["poll_timeout_ms"]}')

print('CONSUMER: conditional reproduction, NOT a measurement of the stopped projector')
root = ROOT/'projector-kafka'
Timer = selected_class(root/'util.py', 'Timer')
Consumer = selected_class(root/'consumer/group.py', 'KafkaConsumer', {'poll', '_poll_once'})
Consumer.poll.__globals__['Timer'] = Timer
for heartbeat_seconds in (0, 1):
    calls = []
    def client_poll(timeout_ms):
        calls.append(timeout_ms)
        if timeout_ms:
            time.sleep(timeout_ms / 1000)
    consumer = Consumer.__new__(Consumer)
    consumer._closed = False
    consumer.config = {'max_poll_records': 250, 'retry_backoff_ms': 100}
    consumer._coordinator = SimpleNamespace(poll=lambda **kw: True,
        time_to_next_poll=lambda: heartbeat_seconds, need_rejoin=lambda: False)
    consumer._update_fetch_positions = lambda **kw: True
    consumer._fetcher = SimpleNamespace(fetched_records=lambda *a, **kw: ({}, False), send_fetches=lambda: [])
    consumer._client = SimpleNamespace(poll=client_poll)
    cpu = time.process_time()
    wall = time.perf_counter()
    consumer.poll(timeout_ms=30, max_records=250)
    wall = time.perf_counter() - wall
    cpu = time.process_time() - cpu
    print(f'forced_heartbeat_seconds={heartbeat_seconds}, poll_window_ms=30, client_poll_calls={len(calls)}, all_timeouts_zero={all(x == 0 for x in calls)}, wall_ms={wall*1000:.2f}, process_cpu_ms={cpu*1000:.2f}')
```

### 2027-01-02T09:18:47.279969+00:00

```sh
python3 /tmp/pms-idle-cpu-recorded/offline_probe.py
```

```text
PRODUCER: same expired/empty state, installed code; no Kafka connection
mirror: resets_per_cycle=0, queued_batches=0, expired_batches=[], next_expiry_ms=1120000, sender_poll_timeout_ms=0
flink: resets_per_cycle=0, queued_batches=0, expired_batches=[], next_expiry_ms=1120000, sender_poll_timeout_ms=0
projector: resets_per_cycle=1, queued_batches=0, expired_batches=[], next_expiry_ms=inf, sender_poll_timeout_ms=inf
CONSUMER: conditional reproduction, NOT a measurement of the stopped projector
forced_heartbeat_seconds=0, poll_window_ms=30, client_poll_calls=31280, all_timeouts_zero=True, wall_ms=30.00, process_cpu_ms=29.94
forced_heartbeat_seconds=1, poll_window_ms=30, client_poll_calls=1, all_timeouts_zero=False, wall_ms=34.07, process_cpu_ms=0.06
exit_code=0
```

Interpretation: both installed 2.2.3 producers leave the expired deadline in place and select zero wait with empty queues. The 2.2.15 producer resets the deadline and does not impose that zero wait. Infinity in this isolated calculation means “no pending producer expiry”; the actual Kafka client still has metadata, request and connection timers.

The synthetic zero-heartbeat consumer branch spends approximately its whole 30 ms window on CPU and calls the mock client thousands of times. The control spends most of its time waiting. Counts and durations vary by host scheduling. Neither branch measures live container throughput or establishes the real projector's heartbeat state. The control can still briefly loop near its final sub-millisecond deadline because Timer.timeout_ms rounds down to an integer; that alone does not establish a sustained full-core problem.

### 2027-01-02T09:18:47.294400+00:00

```sh
docker logs --tail 22 pms-engine-application-price-history-projector-1
```

```text
2027-01-02 07:56:57,766 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 07:56:57,766 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:12:56,932 INFO Closing idle connection 1, last active 899515 ms ago
2027-01-02 08:12:56,932 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 08:12:56,932 INFO Fetch to node 1 failed: Cancelled: <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>
2027-01-02 08:12:56,933 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:12:56,933 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:29:06,999 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 08:29:07,000 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:29:07,000 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:29:07,001 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:29:07,002 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:44:55,051 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 08:44:55,051 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:44:55,051 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:44:55,052 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:44:55,052 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:56:57,489 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 08:56:57,489 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:56:57,491 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:56:57,492 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:56:57,492 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
exit_code=0
```

## Finding 3: idle does not mean there is no internal activity

The stopped projector logs contain idle-connection closes, reconnects and 305000 ms fetch request timeouts, including 08:29, 08:44 and 08:56 UTC. Earlier reports already established host sleep/wake. These logs support investigating connection/coordinator recovery; they do not prove that sleep caused the CPU defect. Producer deadline expiry can happen during ordinary elapsed time without any host sleep.

Flink also performs checkpoints, heartbeats, JVM/Python housekeeping, event-time windows and processing-time timers without fresh source events. The inspected freshness watchdog uses a 48-hour deadline; the price stage does not obviously re-register an immediately firing watchdog timer. No always-ready user timer loop was found. This is a targeted source review, not proof that all Flink operators or Java threads are innocent.

There is no new evidence that increasing or decreasing the Java heap fixes this incident. Memory allocation, JVM GC and Python producer polling are different mechanisms. No stopped-process thread profiler can retrospectively recover the hot threads.

## Proposed remedy — not implemented

1. **Remove the confirmed producer defect first.** Propose pinning kafka-python 2.2.15 in the platform's mirror/history and Flink images as a narrow baseline, matching the version whose producer fix was inspected here. Rebuild under a new immutable demo image tag only after approval. Keep the pms-price-engine reference checkout untouched. Inspect the built images to verify the effective version; a source edit alone does not update an existing image. Version 2.2.15 is a bounded compatibility proposal, not a claim that it is the latest or fixes the projector. Preserve explicit commits, leader_epoch handling, acks, record keys and at-least-once delivery semantics; test them before promotion. The shared history image also affects the S3 writer, so its recovery/checkpoint tests must run again.
2. **Diagnose the projector independently.** Before choosing its fix, add temporary/sampled timing and obtain a short per-thread Python stack sample in a separately authorized controlled run. Record process/thread CPU, empty polls per second, poll wall/CPU time and lag together. If the confirmed path is coordinator/internal zero-wait polling, choose a targeted upstream fix with a regression test, or a tested Kafka client change. Do not prescribe a dependency upgrade as a proven projector fix and do not silently replace group consumption with manual assignment.
3. **Add bounded idle/recovery handling where the evidence supports it.** A small empty-result wait (initially 100 ms, capped 500 ms) is a proposed outer-loop guard, with at most that additional idle-to-active detection delay; it cannot repair a producer background loop or a consumer that spins inside one poll. If measurements confirm a stalled coordinator/client state, close and rebuild the client after bounded recovery attempts with backoff, preserving the committed offset and database idempotency. Avoid reconnecting on every empty poll: an empty result is healthy behavior.
4. **Protect the laptop independently of the fix.** Propose explicit CPU quotas for auxiliary Python services (initial test 0.25 CPU each) and aggregate sustained-CPU alerts/controlled stop in addition to the current memory thresholds (warn 75%, stop 80%). A 0.25 CPU quota still allows a broken process to burn a quarter of a core; it is containment, not root-cause repair. Reserve enough CPU for both Flink jobs and checkpoint recovery; do not lower TaskManager CPU blindly. SIGTERM handling should close clients and release resources without losing offset guarantees.

### Validation plan after approval

- Start with isolated client tests and a short, monitored run; do not immediately launch a long full-stack rehearsal. Record lag to distinguish a drained system from a replay catch-up.
- Send a small known batch, verify arrival and committed offsets, drain the input, then observe at least 5 minutes (longer than the default 120-second producer delivery timeout). This catches the delayed producer spin that a very short idle check can miss.
- Proposed target, subject to architect validation: mirror and projector each average below 5% of one CPU during a genuinely drained 5-minute window, no unexplained full-core thread, bounded empty-poll rate, no lost records, no offset gaps. Do not promise zero idle CPU for Flink; measure JVM and Python threads separately and propose its budget from the corrected baseline.
- Recheck both Flink jobs, checkpoint/savepoint behavior, mirror offset/leader_epoch compatibility, UI projection, Bronze S3 integrity and resume-after-transient-error behavior. Controlled reconnect and host sleep/wake tests are separate from steady idle.
- Stop at the existing memory threshold; propose a separate CPU stop rule (aggregate >150% for 15 seconds during the idle test) before running, since memory limits do not bound CPU.

Trade-off: the narrow producer dependency update is the smallest evidence-backed change and requires no new infrastructure. It may remove one busy core in each affected process, but that benefit is not yet a runtime measurement. A Kafka client migration could improve native-client efficiency but has a larger compatibility and operational cost. More EC2 capacity or a larger heap pays for the busy loop rather than resolving it. Quotas protect resources but can slow catch-up and increase consumer lag.

## What remains unconfirmed

- Which thread accounted for each original CPU sample; the producer defect's exact share of Flink CPU.
- The projector's real hot function and whether its deadline, socket or coordinator state was abnormal.
- Idle resource usage after any fix, sustained loaded throughput, and AWS sizing/cost impact. No post-fix measurements are claimed.
- The separate strategy-only recalculation gap remains open; this investigation does not change it.

No container start, dependency update, runtime patch, image build, restart, commit or push was performed in this investigation.

### Final safety check


### 2027-01-02T09:18:47.306475+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```



## Authorized follow-up: producer client update and deeper offline projector investigation

The user approved updating the mirror/Flink client and continuing projector investigation without starting containers. Earlier “not implemented” statements describe the preceding investigation; this dated follow-up supersedes them for the producer dependency only. No projector recovery fix or container startup is included.

I will update the build pins and give the affected images new tags, then run bounded host-side dependency and recovery tests. Image builds and runtime measurements remain pending because services must stay stopped.

### 2027-01-02T09:20:56.961739+00:00

```sh
uv venv --python /opt/homebrew/bin/python3 /tmp/pms-kafka-client-2215
```

```text
Using CPython 3.14.4 interpreter at: /opt/homebrew/opt/python@3.14/bin/python3.14
Creating virtual environment at: /tmp/pms-kafka-client-2215
Activate with: source /tmp/pms-kafka-client-2215/bin/activate
exit_code=0
```

### 2027-01-02T09:20:57.398274+00:00

```sh
uv pip install --python /tmp/pms-kafka-client-2215/bin/python kafka-python==2.2.15 boto3==1.38.23 'psycopg[binary]==3.2.9'
```

```text
Using Python 3.14.4 environment at: /private/tmp/pms-kafka-client-2215
  × No solution found when resolving dependencies:
  ╰─▶ Because psycopg-binary{implementation_name != 'pypy'}==3.2.9
      has no wheels with a matching Python ABI tag (e.g., `cp314`) and
      psycopg[binary]==3.2.9 depends on psycopg-binary{implementation_name
      != 'pypy'}==3.2.9, we can conclude that psycopg[binary]==3.2.9 cannot
      be used.
      And because you require psycopg[binary]==3.2.9, we can conclude that
      your requirements are unsatisfiable.

      hint: You require CPython 3.14 (`cp314`), but we only found wheels for
      `psycopg-binary` (v3.2.9) with the following Python ABI tags: `cp38`,
      `cp39`, `cp310`, `cp311`, `cp312`, `cp313`
exit_code=1
```

### 2027-01-02T09:20:57.686810+00:00

```sh
uv pip install --target /tmp/pms-kafka-inspect-2217 --no-deps kafka-python==2.2.17
```

```text
Using CPython 3.12.13
Resolved 1 package in 0.48ms
Prepared 1 package in 224ms
Installed 1 package in 5ms
 + kafka-python==2.2.17
exit_code=0
```

### 2027-01-02T09:21:21.363729+00:00

```sh
uv venv --python 3.11 /tmp/pms-kafka-client-tests
```

```text
Using CPython 3.11.14 interpreter at: /opt/homebrew/opt/python@3.11/bin/python3.11
Creating virtual environment at: /tmp/pms-kafka-client-tests
Activate with: source /tmp/pms-kafka-client-tests/bin/activate
exit_code=0
```

### 2027-01-02T09:21:22.840329+00:00

```sh
uv pip install --python /tmp/pms-kafka-client-tests/bin/python kafka-python==2.2.15 boto3==1.38.23 'psycopg[binary]==3.2.9'
```

```text
Using Python 3.11.14 environment at: /private/tmp/pms-kafka-client-tests
Resolved 11 packages in 103ms
Downloading botocore (13.1MiB)
Downloading psycopg-binary (3.9MiB)
 Downloaded psycopg-binary
 Downloaded botocore
Prepared 7 packages in 1.19s
Installed 11 packages in 43ms
 + boto3==1.38.23
 + botocore==1.38.46
 + jmespath==1.1.0
 + kafka-python==2.2.15
 + psycopg==3.2.9
 + psycopg-binary==3.2.9
 + python-dateutil==2.9.0.post0
 + s3transfer==0.13.1
 + six==1.17.0
 + typing-extensions==4.16.0
 + urllib3==2.8.1
exit_code=0
```

### 2027-01-02T09:21:58.893088+00:00

```sh
python3 /tmp/update-pms-kafka-client.py
```

```text

exit_code=0
```

### 2027-01-02T09:21:58.926545+00:00

```sh
git diff -- infra/flink/Dockerfile infra/history/Dockerfile compose.history.aws.yml compose.price-history.yml scripts/start_aws_history.py
```

```text
diff --git a/compose.history.aws.yml b/compose.history.aws.yml
index 837e104..a63d614 100644
--- a/compose.history.aws.yml
+++ b/compose.history.aws.yml
@@ -2,7 +2,7 @@
 # Kafka history readiness has been verified; see docs/runbooks/bronze-history.md.
 services:
   lakehouse-consumer:
-    image: pms-platform-history:0.1
+    image: pms-platform-history:0.2
     mem_limit: 768m
     build:
       context: .
diff --git a/compose.price-history.yml b/compose.price-history.yml
index 65e19e5..96ee5b3 100644
--- a/compose.price-history.yml
+++ b/compose.price-history.yml
@@ -1,19 +1,19 @@
-# Opt-in only: build the pinned upstream Flink image before this overlay.
-# Deploying this image replaces the running jobs and requires a recovery plan.
+# Compatibility image selection plus the opt-in payment replay mirror.
+# Engine defaults already select the same patched image. Use scripts/demo-compose.
 services:
   flink-jobmanager:
-    image: pms-platform-flink-history:0.1
+    image: pms-platform-flink-history:0.3
     build:
       context: .
       dockerfile: infra/flink/Dockerfile
   flink-taskmanager:
-    image: pms-platform-flink-history:0.1
+    image: pms-platform-flink-history:0.3
   flink-submit:
-    image: pms-platform-flink-history:0.1
+    image: pms-platform-flink-history:0.3
     environment:
       PMS_PRICE_HISTORY_TOPIC: price-decision-events.v1
   payment-replay-mirror:
-    image: pms-platform-history:0.1
+    image: pms-platform-history:0.2
     profiles: [payment-replay]
     depends_on:
       kafka: {condition: service_healthy}
diff --git a/infra/flink/Dockerfile b/infra/flink/Dockerfile
index 88292d1..199aa58 100644
--- a/infra/flink/Dockerfile
+++ b/infra/flink/Dockerfile
@@ -1,8 +1,11 @@
-# Build pms-flink-pyflink:2.3.0 using compose.engine.yml first. The base is
+# Build pms-flink-pyflink:2.3.0 from the pinned vendor Dockerfile first. The base is
 # produced from the pinned engine checkout and the platform's locked deps.
 FROM pms-flink-pyflink:2.3.0
 USER root
 COPY infra/flink/patch_price_history_in_sink.py /tmp/patch_price_history.py
-RUN uv pip install --python /app/.venv/bin/python 'kafka-python==2.2.3' && \
+RUN uv pip install --python /app/.venv/bin/python 'kafka-python==2.2.15' && \
+    /app/.venv/bin/python -c "import kafka; from kafka.producer.record_accumulator import RecordAccumulator; assert kafka.__version__ == '2.2.15'; assert hasattr(RecordAccumulator, 'reset_next_batch_expiry_time')" && \
     /app/.venv/bin/python /tmp/patch_price_history.py && rm /tmp/patch_price_history.py
+COPY infra/flink/patch_market_window_weights.py /tmp/patch_market_weights.py
+RUN /app/.venv/bin/python /tmp/patch_market_weights.py && rm /tmp/patch_market_weights.py
 USER flink
diff --git a/infra/history/Dockerfile b/infra/history/Dockerfile
index 9eec4a2..b4d581d 100644
--- a/infra/history/Dockerfile
+++ b/infra/history/Dockerfile
@@ -5,7 +5,8 @@ WORKDIR /app
 COPY --from=engine / /app/
 COPY infra/engine/uv.lock /app/uv.lock
 RUN uv sync --frozen --package lakehouse-consumer && \
-    uv pip install --python /app/.venv/bin/python 'psycopg[binary]==3.2.9' 'kafka-python==2.2.3' 'boto3==1.38.23'
+    uv pip install --python /app/.venv/bin/python 'psycopg[binary]==3.2.9' 'kafka-python==2.2.15' 'boto3==1.38.23' && \
+    /app/.venv/bin/python -c "import kafka; from kafka.producer.record_accumulator import RecordAccumulator; assert kafka.__version__ == '2.2.15'; assert hasattr(RecordAccumulator, 'reset_next_batch_expiry_time')"
 COPY infra/history/run_postgres_catalog.py infra/history/history_checkpoint.py \
      infra/history/kafka_consumer.py infra/history/bronze_consumer.py \
      infra/history/history_recovery.py /app/pms-history/
diff --git a/scripts/start_aws_history.py b/scripts/start_aws_history.py
index 42a4ab6..c40e2f3 100644
--- a/scripts/start_aws_history.py
+++ b/scripts/start_aws_history.py
@@ -44,7 +44,7 @@ def main():
                      PMS_HISTORY_BATCH_SIZE=str(args.batch_size),
                      PMS_HISTORY_ALLOW_RETAINED_START=str(args.allow_retained_start).lower())
     if args.skip_build:
-        if subprocess.call(['docker', 'image', 'inspect', 'pms-platform-history:0.1'], cwd=root, env=build_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) != 0:
+        if subprocess.call(['docker', 'image', 'inspect', 'pms-platform-history:0.2'], cwd=root, env=build_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) != 0:
             raise SystemExit('History consumer not started: local image missing')
     elif subprocess.call(compose + ['build', 'lakehouse-consumer'], cwd=root, env=build_env) != 0:
         raise SystemExit('History consumer not started: image build failed')
exit_code=0
```

### 2027-01-02T09:22:46.746652+00:00

```sh
python3 /tmp/write-pms-kafka-tests.py
```

```text

exit_code=0
```

### 2027-01-02T09:22:47.309453+00:00

```sh
/tmp/pms-kafka-client-tests/bin/python -m unittest discover -s tests -p test_kafka_client_idle.py -v
```

```text
test_active_batch_deadline_is_recomputed_after_reset (test_kafka_client_idle.KafkaClientIdleTests.test_active_batch_deadline_is_recomputed_after_reset) ... ok
test_build_pins_match_tested_client (test_kafka_client_idle.KafkaClientIdleTests.test_build_pins_match_tested_client) ... ok
test_completed_batch_expiry_does_not_force_idle_zero_wait (test_kafka_client_idle.KafkaClientIdleTests.test_completed_batch_expiry_does_not_force_idle_zero_wait) ... ok
test_explicit_offset_commit_keeps_leader_epoch (test_kafka_client_idle.KafkaClientIdleTests.test_explicit_offset_commit_keeps_leader_epoch) ... ok

----------------------------------------------------------------------
Ran 4 tests in 0.001s

OK
exit_code=0
```

### 2027-01-02T09:22:47.486790+00:00

```sh
/tmp/pms-kafka-client-tests/bin/python tests/probes/projector_idle_probe.py /tmp/pms-idle-cpu-recorded/projector-kafka /tmp/pms-kafka-inspect-2217/kafka
```

```text
/tmp/pms-idle-cpu-recorded/projector-kafka: known=True, ensure_ready=True, heartbeat_due_seconds=0, reconnect_requests=0, connected_after_mock=False
conditional consumer follow-on: calls=5107, wall_ms=30.00, cpu_ms=30.00
/tmp/pms-kafka-inspect-2217/kafka: known=True, ensure_ready=True, heartbeat_due_seconds=0, reconnect_requests=1, connected_after_mock=True
exit_code=0
```

### 2027-01-02T09:23:12.934107+00:00

```sh
/tmp/pms-kafka-client-tests/bin/python -m unittest discover -s tests -p 'test_bronze*.py' -v
```

```text
test_non_utf8_payload_is_preserved_as_base64 (test_bronze_consumer.BronzeObjectTests.test_non_utf8_payload_is_preserved_as_base64) ... ok
test_write_batch_has_audit_fields_and_date_only_prefix (test_bronze_consumer.BronzeObjectTests.test_write_batch_has_audit_fields_and_date_only_prefix) ... ok
test_lost_checkpoint_connection_reopens_and_replays_before_committing (test_bronze_recovery_session.SessionRecoveryTests.test_lost_checkpoint_connection_reopens_and_replays_before_committing) ... History session interrupted; error_type=OperationalError retry_seconds=5; reopen from durable checkpoint; expired credentials require host renewal
ok
test_s3_failure_never_commits_checkpoint_and_closes_resources (test_bronze_recovery_session.SessionRecoveryTests.test_s3_failure_never_commits_checkpoint_and_closes_resources) ... ok
test_unavailable_topic_metadata_retries_and_closes_connections (test_bronze_recovery_session.SessionRecoveryTests.test_unavailable_topic_metadata_retries_and_closes_connections) ... ok

----------------------------------------------------------------------
Ran 5 tests in 0.004s

OK
exit_code=0
```

### 2027-01-02T09:23:13.093688+00:00

```sh
/tmp/pms-kafka-client-tests/bin/python -m unittest discover -s tests -p test_history_recovery.py -v
```

```text
test_access_denied_fails_without_retry (test_history_recovery.RecoveryTests.test_access_denied_fails_without_retry) ... ok
test_clock_skew_retries_identical_object_with_new_client (test_history_recovery.RecoveryTests.test_clock_skew_retries_identical_object_with_new_client) ... S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
ok
test_network_and_kafka_timeout_recover_but_retention_gap_stops (test_history_recovery.RecoveryTests.test_network_and_kafka_timeout_recover_but_retention_gap_stops) ... ok
test_retry_exhaustion_is_bounded_and_propagates (test_history_recovery.RecoveryTests.test_retry_exhaustion_is_bounded_and_propagates) ... S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=2/6 retry_seconds=2; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=3/6 retry_seconds=4; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=4/6 retry_seconds=8; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=5/6 retry_seconds=16; same object retained; clock skew requires synchronized system time
ok
test_supervisor_recovers_expired_credentials_and_lost_database (test_history_recovery.RecoveryTests.test_supervisor_recovers_expired_credentials_and_lost_database) ... History session interrupted; error_type=ClientError retry_seconds=5; reopen from durable checkpoint; expired credentials require host renewal
History session interrupted; error_type=OperationalError retry_seconds=10; reopen from durable checkpoint; expired credentials require host renewal
ok

----------------------------------------------------------------------
Ran 5 tests in 0.001s

OK
exit_code=0
```

### 2027-01-02T09:23:13.163267+00:00

```sh
/tmp/pms-kafka-client-tests/bin/python -m unittest discover -s tests -p test_renew_history.py -v
```

```text
test_expiry_threshold_and_force (test_renew_history.RenewalTests.test_expiry_threshold_and_force) ... ok
test_missing_or_malformed_expiration_fails_safe (test_renew_history.RenewalTests.test_missing_or_malformed_expiration_fails_safe) ... ok

----------------------------------------------------------------------
Ran 2 tests in 0.000s

OK
exit_code=0
```

### 2027-01-02T09:23:13.286681+00:00

```sh
scripts/demo-compose config --images
```

```text
confluentinc/cp-kafka:7.6.1
postgres:16.9
localstack/localstack:3.4
alpine:3.20
pms-platform-flink-history:0.3
pms-platform-flink-history:0.3
confluentinc/cp-zookeeper:7.6.1
pms-engine-application-api
pms-engine-application-kafka-connect
pms-engine-application-price-history-projector
confluentinc/cp-kafka:7.6.1
pms-platform-flink-history:0.3
pms-platform-history:0.2
infra-kinesis-kafka-bridge:latest
pms-engine-application-simulator
pms-engine-application-connect-init
exit_code=0
```

### 2027-01-02T09:23:32.346051+00:00

```sh
env PYTHONPATH=/tmp/pms-kafka-client-223-source /tmp/pms-kafka-client-tests/bin/python -m unittest discover -s tests -p test_kafka_client_idle.py -k completed_batch -v
```

```text
test_completed_batch_expiry_does_not_force_idle_zero_wait (test_kafka_client_idle.KafkaClientIdleTests.test_completed_batch_expiry_does_not_force_idle_zero_wait) ... FAIL

======================================================================
FAIL: test_completed_batch_expiry_does_not_force_idle_zero_wait (test_kafka_client_idle.KafkaClientIdleTests.test_completed_batch_expiry_does_not_force_idle_zero_wait)
----------------------------------------------------------------------
Traceback (most recent call last):
  File "/Users/morad/Projects/pms-engine-application/tests/test_kafka_client_idle.py", line 28, in test_completed_batch_expiry_does_not_force_idle_zero_wait
    self.assertGreater(timeout, 0)
AssertionError: 0 not greater than 0

----------------------------------------------------------------------
Ran 1 test in 0.000s

FAILED (failures=1)
exit_code=1
```

### 2027-01-02T09:23:32.369416+00:00

```sh
diff -u /tmp/pms-idle-cpu-recorded/projector-kafka/coordinator/base.py /tmp/pms-kafka-inspect-2217/kafka/coordinator/base.py
```

```text
--- /tmp/pms-idle-cpu-recorded/projector-kafka/coordinator/base.py	2026-12-30 17:24:47
+++ /tmp/pms-kafka-inspect-2217/kafka/coordinator/base.py	2027-01-02 10:20:57
@@ -1120,6 +1120,7 @@
                     self.coordinator._lock.wait(self.coordinator.config['retry_backoff_ms'] / 1000)
 
             elif not self.coordinator.connected():
+                self.coordinator._client.maybe_connect(self.coordinator.coordinator_id)
                 self.coordinator._client._lock.release()
                 self.coordinator._lock.wait(self.coordinator.config['retry_backoff_ms'] / 1000)
exit_code=1
```

### 2027-01-02T09:23:32.408120+00:00

```sh
python3 -c 'from pathlib import Path; import hashlib; p=Path("/tmp/pms-kafka-inspect-2217/kafka"); print((p/"version.py").read_text().strip()); print("coordinator/base.py SHA256",hashlib.sha256((p/"coordinator/base.py").read_bytes()).hexdigest())'
```

```text
__version__ = '2.2.17'
coordinator/base.py SHA256 e0674fc02dbc4b96ba7bb076d1fbf331570bd1829e992e37078262a207847741
exit_code=0
```

### 2027-01-02T09:23:32.451130+00:00

```sh
docker logs --tail 800 pms-engine-application-price-history-projector-1
```

```text
2027-01-02 01:39:12,797 INFO Projected 1 price decisions
2027-01-02 01:39:12,807 INFO Projected 1 price decisions
2027-01-02 01:39:12,817 INFO Projected 1 price decisions
2027-01-02 01:39:12,828 INFO Projected 1 price decisions
2027-01-02 01:39:12,839 INFO Projected 1 price decisions
2027-01-02 01:39:12,848 INFO Projected 1 price decisions
2027-01-02 01:39:12,858 INFO Projected 1 price decisions
2027-01-02 01:39:12,869 INFO Projected 1 price decisions
2027-01-02 01:39:12,878 INFO Projected 1 price decisions
2027-01-02 01:39:12,889 INFO Projected 1 price decisions
2027-01-02 01:39:12,900 INFO Projected 1 price decisions
2027-01-02 01:39:12,910 INFO Projected 1 price decisions
2027-01-02 01:39:12,920 INFO Projected 1 price decisions
2027-01-02 01:39:12,930 INFO Projected 1 price decisions
2027-01-02 01:39:12,941 INFO Projected 1 price decisions
2027-01-02 01:39:12,952 INFO Projected 1 price decisions
2027-01-02 01:39:12,963 INFO Projected 1 price decisions
2027-01-02 01:39:12,973 INFO Projected 1 price decisions
2027-01-02 01:39:12,981 INFO Projected 1 price decisions
2027-01-02 01:39:12,992 INFO Projected 1 price decisions
2027-01-02 01:39:13,003 INFO Projected 1 price decisions
2027-01-02 01:39:13,012 INFO Projected 1 price decisions
2027-01-02 01:39:13,023 INFO Projected 1 price decisions
2027-01-02 01:39:13,031 INFO Projected 1 price decisions
2027-01-02 01:39:13,044 INFO Projected 1 price decisions
2027-01-02 01:39:13,053 INFO Projected 1 price decisions
2027-01-02 01:39:13,062 INFO Projected 1 price decisions
2027-01-02 01:39:13,073 INFO Projected 1 price decisions
2027-01-02 01:39:13,114 INFO Projected 1 price decisions
2027-01-02 01:39:13,123 INFO Projected 1 price decisions
2027-01-02 01:39:13,133 INFO Projected 1 price decisions
2027-01-02 01:39:13,146 INFO Projected 1 price decisions
2027-01-02 01:39:13,157 INFO Projected 1 price decisions
2027-01-02 01:39:13,168 INFO Projected 1 price decisions
2027-01-02 01:39:13,178 INFO Projected 1 price decisions
2027-01-02 01:39:13,189 INFO Projected 1 price decisions
2027-01-02 01:39:13,200 INFO Projected 1 price decisions
2027-01-02 01:39:13,210 INFO Projected 1 price decisions
2027-01-02 01:39:18,606 INFO Projected 1 price decisions
2027-01-02 01:39:18,627 INFO Projected 1 price decisions
2027-01-02 01:39:18,639 INFO Projected 1 price decisions
2027-01-02 01:39:18,657 INFO Projected 1 price decisions
2027-01-02 01:39:18,676 INFO Projected 1 price decisions
2027-01-02 01:39:18,698 INFO Projected 1 price decisions
2027-01-02 01:39:18,707 INFO Projected 1 price decisions
2027-01-02 01:39:18,722 INFO Projected 1 price decisions
2027-01-02 01:39:18,736 INFO Projected 1 price decisions
2027-01-02 01:39:18,752 INFO Projected 1 price decisions
2027-01-02 01:39:18,767 INFO Projected 1 price decisions
2027-01-02 01:39:18,781 INFO Projected 1 price decisions
2027-01-02 01:39:18,798 INFO Projected 1 price decisions
2027-01-02 01:39:18,815 INFO Projected 1 price decisions
2027-01-02 01:39:18,829 INFO Projected 1 price decisions
2027-01-02 01:39:18,843 INFO Projected 1 price decisions
2027-01-02 01:39:18,861 INFO Projected 1 price decisions
2027-01-02 01:39:18,872 INFO Projected 1 price decisions
2027-01-02 01:39:18,886 INFO Projected 1 price decisions
2027-01-02 01:39:18,895 INFO Projected 1 price decisions
2027-01-02 01:39:18,910 INFO Projected 1 price decisions
2027-01-02 01:39:18,926 INFO Projected 1 price decisions
2027-01-02 01:39:18,941 INFO Projected 1 price decisions
2027-01-02 01:39:18,964 INFO Projected 1 price decisions
2027-01-02 01:39:18,983 INFO Projected 1 price decisions
2027-01-02 01:39:18,996 INFO Projected 1 price decisions
2027-01-02 01:39:19,012 INFO Projected 1 price decisions
2027-01-02 01:39:19,025 INFO Projected 1 price decisions
2027-01-02 01:39:19,038 INFO Projected 1 price decisions
2027-01-02 01:39:19,052 INFO Projected 1 price decisions
2027-01-02 01:39:19,066 INFO Projected 1 price decisions
2027-01-02 01:39:19,079 INFO Projected 1 price decisions
2027-01-02 01:39:19,096 INFO Projected 1 price decisions
2027-01-02 01:39:19,106 INFO Projected 1 price decisions
2027-01-02 01:39:19,122 INFO Projected 1 price decisions
2027-01-02 01:39:19,136 INFO Projected 1 price decisions
2027-01-02 01:39:19,149 INFO Projected 1 price decisions
2027-01-02 01:39:19,166 INFO Projected 1 price decisions
2027-01-02 01:39:19,179 INFO Projected 1 price decisions
2027-01-02 01:39:19,191 INFO Projected 1 price decisions
2027-01-02 01:39:19,200 INFO Projected 1 price decisions
2027-01-02 01:39:19,212 INFO Projected 1 price decisions
2027-01-02 01:39:19,225 INFO Projected 1 price decisions
2027-01-02 01:39:19,237 INFO Projected 1 price decisions
2027-01-02 01:39:19,254 INFO Projected 1 price decisions
2027-01-02 01:39:19,269 INFO Projected 1 price decisions
2027-01-02 01:39:19,279 INFO Projected 1 price decisions
2027-01-02 01:39:19,290 INFO Projected 1 price decisions
2027-01-02 01:39:19,303 INFO Projected 1 price decisions
2027-01-02 01:39:19,318 INFO Projected 1 price decisions
2027-01-02 01:39:19,329 INFO Projected 1 price decisions
2027-01-02 01:39:19,340 INFO Projected 1 price decisions
2027-01-02 01:39:19,354 INFO Projected 1 price decisions
2027-01-02 01:39:19,368 INFO Projected 1 price decisions
2027-01-02 01:39:19,380 INFO Projected 1 price decisions
2027-01-02 01:39:19,393 INFO Projected 1 price decisions
2027-01-02 01:39:19,406 INFO Projected 1 price decisions
2027-01-02 01:39:19,420 INFO Projected 1 price decisions
2027-01-02 01:39:19,433 INFO Projected 1 price decisions
2027-01-02 01:39:20,609 INFO Projected 1 price decisions
2027-01-02 01:39:20,625 INFO Projected 1 price decisions
2027-01-02 01:39:20,637 INFO Projected 1 price decisions
2027-01-02 01:39:20,649 INFO Projected 1 price decisions
2027-01-02 01:39:20,665 INFO Projected 1 price decisions
2027-01-02 01:39:27,613 INFO Projected 1 price decisions
2027-01-02 01:39:27,627 INFO Projected 1 price decisions
2027-01-02 01:39:27,638 INFO Projected 1 price decisions
2027-01-02 01:39:27,647 INFO Projected 1 price decisions
2027-01-02 01:39:27,658 INFO Projected 1 price decisions
2027-01-02 01:39:27,667 INFO Projected 1 price decisions
2027-01-02 01:39:27,678 INFO Projected 1 price decisions
2027-01-02 01:39:27,687 INFO Projected 1 price decisions
2027-01-02 01:39:27,697 INFO Projected 1 price decisions
2027-01-02 01:39:27,706 INFO Projected 1 price decisions
2027-01-02 01:39:27,715 INFO Projected 1 price decisions
2027-01-02 01:39:27,725 INFO Projected 1 price decisions
2027-01-02 01:39:27,735 INFO Projected 1 price decisions
2027-01-02 01:39:27,748 INFO Projected 1 price decisions
2027-01-02 01:39:27,757 INFO Projected 1 price decisions
2027-01-02 01:39:27,767 INFO Projected 1 price decisions
2027-01-02 01:39:27,778 INFO Projected 1 price decisions
2027-01-02 01:39:27,787 INFO Projected 1 price decisions
2027-01-02 01:39:27,797 INFO Projected 1 price decisions
2027-01-02 01:39:27,806 INFO Projected 1 price decisions
2027-01-02 01:39:27,819 INFO Projected 1 price decisions
2027-01-02 01:39:27,827 INFO Projected 1 price decisions
2027-01-02 01:39:27,839 INFO Projected 1 price decisions
2027-01-02 01:39:27,849 INFO Projected 1 price decisions
2027-01-02 01:39:27,861 INFO Projected 1 price decisions
2027-01-02 01:39:27,871 INFO Projected 1 price decisions
2027-01-02 01:39:27,881 INFO Projected 1 price decisions
2027-01-02 01:39:27,890 INFO Projected 1 price decisions
2027-01-02 01:39:27,900 INFO Projected 1 price decisions
2027-01-02 01:39:27,909 INFO Projected 1 price decisions
2027-01-02 01:39:27,919 INFO Projected 1 price decisions
2027-01-02 01:39:27,929 INFO Projected 1 price decisions
2027-01-02 01:39:27,940 INFO Projected 1 price decisions
2027-01-02 01:39:27,948 INFO Projected 1 price decisions
2027-01-02 01:39:27,959 INFO Projected 1 price decisions
2027-01-02 01:39:27,969 INFO Projected 1 price decisions
2027-01-02 01:39:27,977 INFO Projected 1 price decisions
2027-01-02 01:39:27,988 INFO Projected 1 price decisions
2027-01-02 01:39:27,997 INFO Projected 1 price decisions
2027-01-02 01:39:28,007 INFO Projected 1 price decisions
2027-01-02 01:39:28,016 INFO Projected 1 price decisions
2027-01-02 01:39:28,025 INFO Projected 1 price decisions
2027-01-02 01:39:28,035 INFO Projected 1 price decisions
2027-01-02 01:39:28,043 INFO Projected 1 price decisions
2027-01-02 01:39:28,053 INFO Projected 1 price decisions
2027-01-02 01:39:28,063 INFO Projected 1 price decisions
2027-01-02 01:39:28,073 INFO Projected 1 price decisions
2027-01-02 01:39:28,082 INFO Projected 1 price decisions
2027-01-02 01:39:28,091 INFO Projected 1 price decisions
2027-01-02 01:39:28,100 INFO Projected 1 price decisions
2027-01-02 01:39:28,107 INFO Projected 1 price decisions
2027-01-02 01:39:28,115 INFO Projected 1 price decisions
2027-01-02 01:39:28,124 INFO Projected 1 price decisions
2027-01-02 01:39:28,133 INFO Projected 1 price decisions
2027-01-02 01:39:28,142 INFO Projected 1 price decisions
2027-01-02 01:39:28,151 INFO Projected 1 price decisions
2027-01-02 01:39:28,160 INFO Projected 1 price decisions
2027-01-02 01:39:28,169 INFO Projected 1 price decisions
2027-01-02 01:39:28,177 INFO Projected 1 price decisions
2027-01-02 01:39:28,186 INFO Projected 1 price decisions
2027-01-02 01:39:28,194 INFO Projected 1 price decisions
2027-01-02 01:39:28,204 INFO Projected 1 price decisions
2027-01-02 01:39:28,214 INFO Projected 1 price decisions
2027-01-02 01:39:28,223 INFO Projected 1 price decisions
2027-01-02 01:39:34,598 INFO Projected 1 price decisions
2027-01-02 01:39:34,609 INFO Projected 1 price decisions
2027-01-02 01:39:34,621 INFO Projected 1 price decisions
2027-01-02 01:39:34,630 INFO Projected 1 price decisions
2027-01-02 01:39:34,639 INFO Projected 1 price decisions
2027-01-02 01:39:34,650 INFO Projected 1 price decisions
2027-01-02 01:39:34,659 INFO Projected 1 price decisions
2027-01-02 01:39:34,669 INFO Projected 1 price decisions
2027-01-02 01:39:34,679 INFO Projected 1 price decisions
2027-01-02 01:39:34,688 INFO Projected 1 price decisions
2027-01-02 01:39:34,698 INFO Projected 1 price decisions
2027-01-02 01:39:34,707 INFO Projected 1 price decisions
2027-01-02 01:39:34,716 INFO Projected 1 price decisions
2027-01-02 01:39:34,725 INFO Projected 1 price decisions
2027-01-02 01:39:34,734 INFO Projected 1 price decisions
2027-01-02 01:39:34,743 INFO Projected 1 price decisions
2027-01-02 01:39:34,752 INFO Projected 1 price decisions
2027-01-02 01:39:34,762 INFO Projected 1 price decisions
2027-01-02 01:39:34,771 INFO Projected 1 price decisions
2027-01-02 01:39:34,780 INFO Projected 1 price decisions
2027-01-02 01:39:34,789 INFO Projected 1 price decisions
2027-01-02 01:39:34,798 INFO Projected 1 price decisions
2027-01-02 01:39:34,807 INFO Projected 1 price decisions
2027-01-02 01:39:34,815 INFO Projected 1 price decisions
2027-01-02 01:39:34,825 INFO Projected 1 price decisions
2027-01-02 01:39:34,833 INFO Projected 1 price decisions
2027-01-02 01:39:34,842 INFO Projected 1 price decisions
2027-01-02 01:39:34,850 INFO Projected 1 price decisions
2027-01-02 01:39:34,858 INFO Projected 1 price decisions
2027-01-02 01:39:34,866 INFO Projected 1 price decisions
2027-01-02 01:39:34,874 INFO Projected 1 price decisions
2027-01-02 01:39:34,884 INFO Projected 1 price decisions
2027-01-02 01:39:34,893 INFO Projected 1 price decisions
2027-01-02 01:39:34,905 INFO Projected 1 price decisions
2027-01-02 01:39:34,912 INFO Projected 1 price decisions
2027-01-02 01:39:34,921 INFO Projected 1 price decisions
2027-01-02 01:39:34,929 INFO Projected 1 price decisions
2027-01-02 01:39:34,939 INFO Projected 1 price decisions
2027-01-02 01:39:34,947 INFO Projected 1 price decisions
2027-01-02 01:39:34,954 INFO Projected 1 price decisions
2027-01-02 01:39:34,964 INFO Projected 1 price decisions
2027-01-02 01:39:34,972 INFO Projected 1 price decisions
2027-01-02 01:39:34,982 INFO Projected 1 price decisions
2027-01-02 01:39:34,990 INFO Projected 1 price decisions
2027-01-02 01:39:34,998 INFO Projected 1 price decisions
2027-01-02 01:39:35,005 INFO Projected 1 price decisions
2027-01-02 01:39:35,013 INFO Projected 1 price decisions
2027-01-02 01:39:35,021 INFO Projected 1 price decisions
2027-01-02 01:39:35,029 INFO Projected 1 price decisions
2027-01-02 01:39:35,038 INFO Projected 1 price decisions
2027-01-02 01:39:35,046 INFO Projected 1 price decisions
2027-01-02 01:39:35,055 INFO Projected 1 price decisions
2027-01-02 01:39:35,065 INFO Projected 1 price decisions
2027-01-02 01:39:35,073 INFO Projected 1 price decisions
2027-01-02 01:39:35,081 INFO Projected 1 price decisions
2027-01-02 01:39:35,089 INFO Projected 1 price decisions
2027-01-02 01:39:35,097 INFO Projected 1 price decisions
2027-01-02 01:39:35,106 INFO Projected 1 price decisions
2027-01-02 01:39:35,114 INFO Projected 1 price decisions
2027-01-02 01:39:35,124 INFO Projected 1 price decisions
2027-01-02 01:39:36,593 INFO Projected 1 price decisions
2027-01-02 01:39:36,603 INFO Projected 1 price decisions
2027-01-02 01:39:36,612 INFO Projected 1 price decisions
2027-01-02 01:39:36,620 INFO Projected 1 price decisions
2027-01-02 01:40:33,600 INFO Projected 1 price decisions
2027-01-02 01:40:33,611 INFO Projected 1 price decisions
2027-01-02 01:40:33,620 INFO Projected 1 price decisions
2027-01-02 01:40:33,630 INFO Projected 1 price decisions
2027-01-02 01:40:33,640 INFO Projected 1 price decisions
2027-01-02 01:40:33,651 INFO Projected 1 price decisions
2027-01-02 01:40:33,660 INFO Projected 1 price decisions
2027-01-02 01:40:33,670 INFO Projected 1 price decisions
2027-01-02 01:40:33,680 INFO Projected 1 price decisions
2027-01-02 01:40:33,687 INFO Projected 1 price decisions
2027-01-02 01:40:33,697 INFO Projected 1 price decisions
2027-01-02 01:40:33,706 INFO Projected 1 price decisions
2027-01-02 01:40:33,715 INFO Projected 1 price decisions
2027-01-02 01:40:33,724 INFO Projected 1 price decisions
2027-01-02 01:40:33,733 INFO Projected 1 price decisions
2027-01-02 01:40:33,741 INFO Projected 1 price decisions
2027-01-02 01:40:33,750 INFO Projected 1 price decisions
2027-01-02 01:40:33,759 INFO Projected 1 price decisions
2027-01-02 01:40:33,768 INFO Projected 1 price decisions
2027-01-02 01:40:33,776 INFO Projected 1 price decisions
2027-01-02 01:40:33,785 INFO Projected 1 price decisions
2027-01-02 01:40:33,794 INFO Projected 1 price decisions
2027-01-02 01:40:33,802 INFO Projected 1 price decisions
2027-01-02 01:40:33,811 INFO Projected 1 price decisions
2027-01-02 01:40:33,820 INFO Projected 1 price decisions
2027-01-02 01:40:33,827 INFO Projected 1 price decisions
2027-01-02 01:40:33,835 INFO Projected 1 price decisions
2027-01-02 01:40:33,843 INFO Projected 1 price decisions
2027-01-02 01:40:33,851 INFO Projected 1 price decisions
2027-01-02 01:40:33,859 INFO Projected 1 price decisions
2027-01-02 01:40:33,867 INFO Projected 1 price decisions
2027-01-02 01:40:33,875 INFO Projected 1 price decisions
2027-01-02 01:40:33,884 INFO Projected 1 price decisions
2027-01-02 01:40:33,892 INFO Projected 1 price decisions
2027-01-02 01:40:33,902 INFO Projected 1 price decisions
2027-01-02 01:40:33,910 INFO Projected 1 price decisions
2027-01-02 01:40:33,918 INFO Projected 1 price decisions
2027-01-02 01:40:33,927 INFO Projected 1 price decisions
2027-01-02 01:40:33,935 INFO Projected 1 price decisions
2027-01-02 01:40:33,945 INFO Projected 1 price decisions
2027-01-02 01:40:33,954 INFO Projected 1 price decisions
2027-01-02 01:40:33,963 INFO Projected 1 price decisions
2027-01-02 01:40:33,972 INFO Projected 1 price decisions
2027-01-02 01:40:33,983 INFO Projected 1 price decisions
2027-01-02 01:40:33,991 INFO Projected 1 price decisions
2027-01-02 01:40:34,000 INFO Projected 1 price decisions
2027-01-02 01:40:34,010 INFO Projected 1 price decisions
2027-01-02 01:40:34,020 INFO Projected 1 price decisions
2027-01-02 01:40:34,030 INFO Projected 1 price decisions
2027-01-02 01:40:34,041 INFO Projected 1 price decisions
2027-01-02 01:40:34,052 INFO Projected 1 price decisions
2027-01-02 01:40:34,062 INFO Projected 1 price decisions
2027-01-02 01:40:34,071 INFO Projected 1 price decisions
2027-01-02 01:40:34,080 INFO Projected 1 price decisions
2027-01-02 01:40:34,089 INFO Projected 1 price decisions
2027-01-02 01:40:34,098 INFO Projected 1 price decisions
2027-01-02 01:40:34,106 INFO Projected 1 price decisions
2027-01-02 01:40:34,116 INFO Projected 1 price decisions
2027-01-02 01:40:34,125 INFO Projected 1 price decisions
2027-01-02 01:40:34,133 INFO Projected 1 price decisions
2027-01-02 01:40:34,143 INFO Projected 1 price decisions
2027-01-02 01:40:34,151 INFO Projected 1 price decisions
2027-01-02 01:40:34,159 INFO Projected 1 price decisions
2027-01-02 01:40:34,168 INFO Projected 1 price decisions
2027-01-02 01:40:34,176 INFO Projected 1 price decisions
2027-01-02 01:40:34,186 INFO Projected 1 price decisions
2027-01-02 01:40:34,195 INFO Projected 1 price decisions
2027-01-02 01:40:34,203 INFO Projected 1 price decisions
2027-01-02 01:40:34,212 INFO Projected 1 price decisions
2027-01-02 01:40:34,220 INFO Projected 1 price decisions
2027-01-02 01:40:34,230 INFO Projected 1 price decisions
2027-01-02 01:40:34,239 INFO Projected 1 price decisions
2027-01-02 01:40:34,249 INFO Projected 1 price decisions
2027-01-02 01:40:34,258 INFO Projected 1 price decisions
2027-01-02 01:40:34,268 INFO Projected 1 price decisions
2027-01-02 01:40:34,278 INFO Projected 1 price decisions
2027-01-02 01:40:34,287 INFO Projected 1 price decisions
2027-01-02 01:40:34,295 INFO Projected 1 price decisions
2027-01-02 01:40:34,307 INFO Projected 1 price decisions
2027-01-02 01:40:34,319 INFO Projected 1 price decisions
2027-01-02 01:40:34,332 INFO Projected 1 price decisions
2027-01-02 01:40:34,344 INFO Projected 1 price decisions
2027-01-02 01:40:34,355 INFO Projected 1 price decisions
2027-01-02 01:40:34,365 INFO Projected 1 price decisions
2027-01-02 01:40:34,374 INFO Projected 1 price decisions
2027-01-02 01:40:34,383 INFO Projected 1 price decisions
2027-01-02 01:40:34,391 INFO Projected 1 price decisions
2027-01-02 01:40:34,400 INFO Projected 1 price decisions
2027-01-02 01:40:34,408 INFO Projected 1 price decisions
2027-01-02 01:40:34,417 INFO Projected 1 price decisions
2027-01-02 01:40:34,425 INFO Projected 1 price decisions
2027-01-02 01:40:34,433 INFO Projected 1 price decisions
2027-01-02 01:40:34,441 INFO Projected 1 price decisions
2027-01-02 01:40:34,449 INFO Projected 1 price decisions
2027-01-02 01:40:34,457 INFO Projected 1 price decisions
2027-01-02 01:40:34,467 INFO Projected 1 price decisions
2027-01-02 01:40:34,476 INFO Projected 1 price decisions
2027-01-02 01:40:34,484 INFO Projected 1 price decisions
2027-01-02 01:40:34,492 INFO Projected 1 price decisions
2027-01-02 01:40:34,501 INFO Projected 1 price decisions
2027-01-02 01:40:34,511 INFO Projected 1 price decisions
2027-01-02 01:40:34,520 INFO Projected 1 price decisions
2027-01-02 01:40:34,529 INFO Projected 1 price decisions
2027-01-02 01:40:34,537 INFO Projected 1 price decisions
2027-01-02 01:40:34,545 INFO Projected 1 price decisions
2027-01-02 01:40:34,555 INFO Projected 1 price decisions
2027-01-02 01:40:34,564 INFO Projected 1 price decisions
2027-01-02 01:40:34,572 INFO Projected 1 price decisions
2027-01-02 01:40:34,581 INFO Projected 1 price decisions
2027-01-02 01:40:34,590 INFO Projected 1 price decisions
2027-01-02 01:40:34,598 INFO Projected 1 price decisions
2027-01-02 01:40:34,606 INFO Projected 1 price decisions
2027-01-02 01:40:34,614 INFO Projected 1 price decisions
2027-01-02 01:40:34,623 INFO Projected 1 price decisions
2027-01-02 01:40:34,631 INFO Projected 1 price decisions
2027-01-02 01:40:34,639 INFO Projected 1 price decisions
2027-01-02 01:40:34,647 INFO Projected 1 price decisions
2027-01-02 01:40:34,655 INFO Projected 1 price decisions
2027-01-02 01:40:34,666 INFO Projected 1 price decisions
2027-01-02 01:40:34,674 INFO Projected 1 price decisions
2027-01-02 01:41:12,604 INFO Projected 1 price decisions
2027-01-02 01:41:12,633 INFO Projected 1 price decisions
2027-01-02 01:41:12,650 INFO Projected 1 price decisions
2027-01-02 01:41:12,669 INFO Projected 1 price decisions
2027-01-02 01:41:12,683 INFO Projected 1 price decisions
2027-01-02 01:41:12,703 INFO Projected 1 price decisions
2027-01-02 01:41:12,729 INFO Projected 1 price decisions
2027-01-02 01:41:12,744 INFO Projected 1 price decisions
2027-01-02 01:41:12,759 INFO Projected 1 price decisions
2027-01-02 01:41:12,770 INFO Projected 1 price decisions
2027-01-02 01:41:12,786 INFO Projected 1 price decisions
2027-01-02 01:41:12,817 INFO Projected 1 price decisions
2027-01-02 01:41:12,833 INFO Projected 1 price decisions
2027-01-02 01:41:12,848 INFO Projected 1 price decisions
2027-01-02 01:41:12,863 INFO Projected 1 price decisions
2027-01-02 01:41:12,880 INFO Projected 1 price decisions
2027-01-02 01:41:12,895 INFO Projected 1 price decisions
2027-01-02 01:41:12,912 INFO Projected 1 price decisions
2027-01-02 01:41:12,936 INFO Projected 1 price decisions
2027-01-02 01:41:12,965 INFO Projected 1 price decisions
2027-01-02 01:41:12,993 INFO Projected 1 price decisions
2027-01-02 01:41:13,008 INFO Projected 1 price decisions
2027-01-02 01:41:13,024 INFO Projected 1 price decisions
2027-01-02 01:41:13,041 INFO Projected 1 price decisions
2027-01-02 01:41:13,060 INFO Projected 1 price decisions
2027-01-02 01:41:13,084 INFO Projected 1 price decisions
2027-01-02 01:41:13,104 INFO Projected 1 price decisions
2027-01-02 01:41:13,131 INFO Projected 1 price decisions
2027-01-02 01:41:13,147 INFO Projected 1 price decisions
2027-01-02 01:41:13,171 INFO Projected 1 price decisions
2027-01-02 01:41:13,202 INFO Projected 1 price decisions
2027-01-02 01:41:13,230 INFO Projected 1 price decisions
2027-01-02 01:41:13,271 INFO Projected 1 price decisions
2027-01-02 01:41:13,291 INFO Projected 1 price decisions
2027-01-02 01:41:13,304 INFO Projected 1 price decisions
2027-01-02 01:41:13,321 INFO Projected 1 price decisions
2027-01-02 01:41:13,344 INFO Projected 1 price decisions
2027-01-02 01:41:13,357 INFO Projected 1 price decisions
2027-01-02 01:41:13,374 INFO Projected 1 price decisions
2027-01-02 01:41:13,407 INFO Projected 1 price decisions
2027-01-02 01:41:13,432 INFO Projected 1 price decisions
2027-01-02 01:41:13,451 INFO Projected 1 price decisions
2027-01-02 01:41:13,471 INFO Projected 1 price decisions
2027-01-02 01:41:13,505 INFO Projected 1 price decisions
2027-01-02 01:41:13,524 INFO Projected 1 price decisions
2027-01-02 01:41:13,543 INFO Projected 1 price decisions
2027-01-02 01:41:13,561 INFO Projected 1 price decisions
2027-01-02 01:41:13,579 INFO Projected 1 price decisions
2027-01-02 01:41:13,604 INFO Projected 1 price decisions
2027-01-02 01:41:13,623 INFO Projected 1 price decisions
2027-01-02 01:41:13,650 INFO Projected 1 price decisions
2027-01-02 01:41:13,682 INFO Projected 1 price decisions
2027-01-02 01:41:13,697 INFO Projected 1 price decisions
2027-01-02 01:41:13,708 INFO Projected 1 price decisions
2027-01-02 01:41:13,735 INFO Projected 1 price decisions
2027-01-02 01:41:13,755 INFO Projected 1 price decisions
2027-01-02 01:41:13,778 INFO Projected 1 price decisions
2027-01-02 01:41:13,797 INFO Projected 1 price decisions
2027-01-02 01:41:13,814 INFO Projected 1 price decisions
2027-01-02 01:41:13,831 INFO Projected 1 price decisions
2027-01-02 01:41:13,846 INFO Projected 1 price decisions
2027-01-02 01:41:13,874 INFO Projected 1 price decisions
2027-01-02 01:41:13,908 INFO Projected 1 price decisions
2027-01-02 01:41:13,923 INFO Projected 1 price decisions
2027-01-02 01:41:13,952 INFO Projected 1 price decisions
2027-01-02 01:41:13,969 INFO Projected 1 price decisions
2027-01-02 01:41:13,995 INFO Projected 1 price decisions
2027-01-02 01:41:14,026 INFO Projected 1 price decisions
2027-01-02 01:41:14,048 INFO Projected 1 price decisions
2027-01-02 01:41:14,070 INFO Projected 1 price decisions
2027-01-02 01:41:14,087 INFO Projected 1 price decisions
2027-01-02 01:41:14,114 INFO Projected 1 price decisions
2027-01-02 01:41:14,131 INFO Projected 1 price decisions
2027-01-02 01:41:14,155 INFO Projected 1 price decisions
2027-01-02 01:41:14,168 INFO Projected 1 price decisions
2027-01-02 01:41:14,188 INFO Projected 1 price decisions
2027-01-02 01:41:14,203 INFO Projected 1 price decisions
2027-01-02 01:41:14,226 INFO Projected 1 price decisions
2027-01-02 01:41:14,246 INFO Projected 1 price decisions
2027-01-02 01:41:14,260 INFO Projected 1 price decisions
2027-01-02 01:41:14,277 INFO Projected 1 price decisions
2027-01-02 01:41:14,296 INFO Projected 1 price decisions
2027-01-02 01:41:14,312 INFO Projected 1 price decisions
2027-01-02 01:41:14,338 INFO Projected 1 price decisions
2027-01-02 01:41:14,351 INFO Projected 1 price decisions
2027-01-02 01:41:14,363 INFO Projected 1 price decisions
2027-01-02 01:41:14,376 INFO Projected 1 price decisions
2027-01-02 01:41:14,392 INFO Projected 1 price decisions
2027-01-02 01:41:14,404 INFO Projected 1 price decisions
2027-01-02 01:41:14,418 INFO Projected 1 price decisions
2027-01-02 01:41:14,433 INFO Projected 1 price decisions
2027-01-02 01:41:14,448 INFO Projected 1 price decisions
2027-01-02 01:41:14,465 INFO Projected 1 price decisions
2027-01-02 01:41:14,482 INFO Projected 1 price decisions
2027-01-02 01:41:14,498 INFO Projected 1 price decisions
2027-01-02 01:41:14,523 INFO Projected 1 price decisions
2027-01-02 01:41:14,551 INFO Projected 1 price decisions
2027-01-02 01:41:14,564 INFO Projected 1 price decisions
2027-01-02 01:41:14,582 INFO Projected 1 price decisions
2027-01-02 01:41:14,606 INFO Projected 1 price decisions
2027-01-02 01:41:14,616 INFO Projected 1 price decisions
2027-01-02 01:41:14,634 INFO Projected 1 price decisions
2027-01-02 01:41:14,652 INFO Projected 1 price decisions
2027-01-02 01:41:14,671 INFO Projected 1 price decisions
2027-01-02 01:41:14,698 INFO Projected 1 price decisions
2027-01-02 01:41:14,725 INFO Projected 1 price decisions
2027-01-02 01:41:14,745 INFO Projected 1 price decisions
2027-01-02 01:41:14,765 INFO Projected 1 price decisions
2027-01-02 01:41:14,793 INFO Projected 1 price decisions
2027-01-02 01:41:14,812 INFO Projected 1 price decisions
2027-01-02 01:41:14,827 INFO Projected 1 price decisions
2027-01-02 01:41:14,839 INFO Projected 1 price decisions
2027-01-02 01:41:14,852 INFO Projected 1 price decisions
2027-01-02 01:41:14,869 INFO Projected 1 price decisions
2027-01-02 01:41:14,882 INFO Projected 1 price decisions
2027-01-02 01:41:14,897 INFO Projected 1 price decisions
2027-01-02 01:41:14,912 INFO Projected 1 price decisions
2027-01-02 01:41:14,935 INFO Projected 1 price decisions
2027-01-02 01:41:14,956 INFO Projected 1 price decisions
2027-01-02 01:41:16,601 INFO Projected 1 price decisions
2027-01-02 01:41:16,629 INFO Projected 1 price decisions
2027-01-02 01:41:18,604 INFO Projected 1 price decisions
2027-01-02 01:41:18,628 INFO Projected 1 price decisions
2027-01-02 01:41:18,640 INFO Projected 1 price decisions
2027-01-02 01:41:18,654 INFO Projected 1 price decisions
2027-01-02 01:41:18,669 INFO Projected 1 price decisions
2027-01-02 01:41:18,685 INFO Projected 1 price decisions
2027-01-02 01:41:18,708 INFO Projected 1 price decisions
2027-01-02 01:41:18,731 INFO Projected 1 price decisions
2027-01-02 01:41:18,741 INFO Projected 1 price decisions
2027-01-02 01:41:18,760 INFO Projected 1 price decisions
2027-01-02 01:41:18,785 INFO Projected 1 price decisions
2027-01-02 01:41:18,811 INFO Projected 1 price decisions
2027-01-02 01:41:18,826 INFO Projected 1 price decisions
2027-01-02 01:41:18,846 INFO Projected 1 price decisions
2027-01-02 01:41:18,871 INFO Projected 1 price decisions
2027-01-02 01:41:18,890 INFO Projected 1 price decisions
2027-01-02 01:41:18,900 INFO Projected 1 price decisions
2027-01-02 01:41:18,923 INFO Projected 1 price decisions
2027-01-02 01:41:18,935 INFO Projected 1 price decisions
2027-01-02 01:41:18,951 INFO Projected 1 price decisions
2027-01-02 01:41:18,964 INFO Projected 1 price decisions
2027-01-02 01:41:18,980 INFO Projected 1 price decisions
2027-01-02 01:41:19,005 INFO Projected 1 price decisions
2027-01-02 01:41:19,030 INFO Projected 1 price decisions
2027-01-02 01:41:19,049 INFO Projected 1 price decisions
2027-01-02 01:41:19,067 INFO Projected 1 price decisions
2027-01-02 01:41:19,079 INFO Projected 1 price decisions
2027-01-02 01:41:19,104 INFO Projected 1 price decisions
2027-01-02 01:41:19,118 INFO Projected 1 price decisions
2027-01-02 01:41:19,131 INFO Projected 1 price decisions
2027-01-02 01:41:26,601 INFO Projected 1 price decisions
2027-01-02 01:41:26,628 INFO Projected 1 price decisions
2027-01-02 01:41:26,642 INFO Projected 1 price decisions
2027-01-02 01:41:26,656 INFO Projected 1 price decisions
2027-01-02 01:41:26,679 INFO Projected 1 price decisions
2027-01-02 01:41:26,699 INFO Projected 1 price decisions
2027-01-02 01:41:26,713 INFO Projected 1 price decisions
2027-01-02 01:41:26,730 INFO Projected 1 price decisions
2027-01-02 01:41:26,751 INFO Projected 1 price decisions
2027-01-02 01:41:26,783 INFO Projected 1 price decisions
2027-01-02 01:41:26,801 INFO Projected 1 price decisions
2027-01-02 01:41:26,813 INFO Projected 1 price decisions
2027-01-02 01:41:26,835 INFO Projected 1 price decisions
2027-01-02 01:41:26,849 INFO Projected 1 price decisions
2027-01-02 01:41:26,858 INFO Projected 1 price decisions
2027-01-02 01:41:26,878 INFO Projected 1 price decisions
2027-01-02 01:41:26,894 INFO Projected 1 price decisions
2027-01-02 01:41:26,907 INFO Projected 1 price decisions
2027-01-02 01:41:26,927 INFO Projected 1 price decisions
2027-01-02 01:41:26,943 INFO Projected 1 price decisions
2027-01-02 01:41:26,964 INFO Projected 1 price decisions
2027-01-02 01:41:26,981 INFO Projected 1 price decisions
2027-01-02 01:41:27,012 INFO Projected 1 price decisions
2027-01-02 01:41:27,037 INFO Projected 1 price decisions
2027-01-02 01:41:27,108 INFO Projected 1 price decisions
2027-01-02 01:41:27,137 INFO Projected 1 price decisions
2027-01-02 01:41:27,155 INFO Projected 1 price decisions
2027-01-02 01:41:27,188 INFO Projected 1 price decisions
2027-01-02 01:41:27,209 INFO Projected 1 price decisions
2027-01-02 01:41:27,224 INFO Projected 1 price decisions
2027-01-02 01:41:27,236 INFO Projected 1 price decisions
2027-01-02 01:41:27,251 INFO Projected 1 price decisions
2027-01-02 01:41:27,264 INFO Projected 1 price decisions
2027-01-02 01:41:27,274 INFO Projected 1 price decisions
2027-01-02 01:41:27,289 INFO Projected 1 price decisions
2027-01-02 01:41:27,314 INFO Projected 1 price decisions
2027-01-02 01:41:27,334 INFO Projected 1 price decisions
2027-01-02 01:41:27,353 INFO Projected 1 price decisions
2027-01-02 01:41:27,362 INFO Projected 1 price decisions
2027-01-02 01:41:27,384 INFO Projected 1 price decisions
2027-01-02 01:41:27,405 INFO Projected 1 price decisions
2027-01-02 01:41:27,424 INFO Projected 1 price decisions
2027-01-02 01:41:27,434 INFO Projected 1 price decisions
2027-01-02 01:41:27,446 INFO Projected 1 price decisions
2027-01-02 01:41:27,472 INFO Projected 1 price decisions
2027-01-02 01:41:27,497 INFO Projected 1 price decisions
2027-01-02 01:41:27,513 INFO Projected 1 price decisions
2027-01-02 01:41:27,534 INFO Projected 1 price decisions
2027-01-02 01:41:27,557 INFO Projected 1 price decisions
2027-01-02 01:41:27,568 INFO Projected 1 price decisions
2027-01-02 01:41:27,590 INFO Projected 1 price decisions
2027-01-02 01:41:27,602 INFO Projected 1 price decisions
2027-01-02 01:41:27,640 INFO Projected 1 price decisions
2027-01-02 01:41:27,657 INFO Projected 1 price decisions
2027-01-02 01:41:27,672 INFO Projected 1 price decisions
2027-01-02 01:41:27,689 INFO Projected 1 price decisions
2027-01-02 01:41:27,713 INFO Projected 1 price decisions
2027-01-02 01:41:27,726 INFO Projected 1 price decisions
2027-01-02 01:41:27,745 INFO Projected 1 price decisions
2027-01-02 01:41:27,758 INFO Projected 1 price decisions
2027-01-02 01:41:27,788 INFO Projected 1 price decisions
2027-01-02 01:41:27,806 INFO Projected 1 price decisions
2027-01-02 01:41:27,826 INFO Projected 1 price decisions
2027-01-02 01:41:27,852 INFO Projected 1 price decisions
2027-01-02 01:41:27,867 INFO Projected 1 price decisions
2027-01-02 01:41:27,907 INFO Projected 1 price decisions
2027-01-02 01:41:27,922 INFO Projected 1 price decisions
2027-01-02 01:41:27,934 INFO Projected 1 price decisions
2027-01-02 01:41:27,949 INFO Projected 1 price decisions
2027-01-02 01:41:27,963 INFO Projected 1 price decisions
2027-01-02 01:41:27,975 INFO Projected 1 price decisions
2027-01-02 01:41:27,994 INFO Projected 1 price decisions
2027-01-02 01:41:28,022 INFO Projected 1 price decisions
2027-01-02 01:41:28,047 INFO Projected 1 price decisions
2027-01-02 01:41:28,067 INFO Projected 1 price decisions
2027-01-02 01:41:28,083 INFO Projected 1 price decisions
2027-01-02 01:41:28,112 INFO Projected 1 price decisions
2027-01-02 01:41:28,130 INFO Projected 1 price decisions
2027-01-02 01:41:28,159 INFO Projected 1 price decisions
2027-01-02 01:41:28,181 INFO Projected 1 price decisions
2027-01-02 01:41:28,212 INFO Projected 1 price decisions
2027-01-02 01:41:28,230 INFO Projected 1 price decisions
2027-01-02 01:41:28,255 INFO Projected 1 price decisions
2027-01-02 01:41:28,272 INFO Projected 1 price decisions
2027-01-02 01:41:28,286 INFO Projected 1 price decisions
2027-01-02 01:41:28,298 INFO Projected 1 price decisions
2027-01-02 01:41:28,325 INFO Projected 1 price decisions
2027-01-02 01:41:28,340 INFO Projected 1 price decisions
2027-01-02 01:41:28,351 INFO Projected 1 price decisions
2027-01-02 01:41:28,367 INFO Projected 1 price decisions
2027-01-02 01:41:28,379 INFO Projected 1 price decisions
2027-01-02 01:41:28,406 INFO Projected 1 price decisions
2027-01-02 01:41:28,422 INFO Projected 1 price decisions
2027-01-02 01:41:28,436 INFO Projected 1 price decisions
2027-01-02 01:41:28,452 INFO Projected 1 price decisions
2027-01-02 01:41:28,463 INFO Projected 1 price decisions
2027-01-02 01:41:28,477 INFO Projected 1 price decisions
2027-01-02 01:41:28,487 INFO Projected 1 price decisions
2027-01-02 01:41:28,512 INFO Projected 1 price decisions
2027-01-02 01:41:28,523 INFO Projected 1 price decisions
2027-01-02 01:41:28,542 INFO Projected 1 price decisions
2027-01-02 01:41:28,556 INFO Projected 1 price decisions
2027-01-02 01:41:28,573 INFO Projected 1 price decisions
2027-01-02 01:41:28,585 INFO Projected 1 price decisions
2027-01-02 01:41:28,602 INFO Projected 1 price decisions
2027-01-02 01:41:28,626 INFO Projected 1 price decisions
2027-01-02 01:41:28,638 INFO Projected 1 price decisions
2027-01-02 01:41:28,665 INFO Projected 1 price decisions
2027-01-02 01:41:28,681 INFO Projected 1 price decisions
2027-01-02 01:41:28,709 INFO Projected 1 price decisions
2027-01-02 01:41:28,731 INFO Projected 1 price decisions
2027-01-02 01:41:28,752 INFO Projected 1 price decisions
2027-01-02 01:41:28,773 INFO Projected 1 price decisions
2027-01-02 01:41:28,808 INFO Projected 1 price decisions
2027-01-02 01:41:28,822 INFO Projected 1 price decisions
2027-01-02 01:41:28,838 INFO Projected 1 price decisions
2027-01-02 01:41:28,852 INFO Projected 1 price decisions
2027-01-02 01:41:30,597 INFO Projected 1 price decisions
2027-01-02 01:41:30,612 INFO Projected 1 price decisions
2027-01-02 01:41:30,626 INFO Projected 1 price decisions
2027-01-02 01:41:30,640 INFO Projected 1 price decisions
2027-01-02 01:41:30,658 INFO Projected 1 price decisions
2027-01-02 01:41:30,674 INFO Projected 1 price decisions
2027-01-02 01:41:30,694 INFO Projected 1 price decisions
2027-01-02 01:41:30,705 INFO Projected 1 price decisions
2027-01-02 01:41:30,717 INFO Projected 1 price decisions
2027-01-02 01:41:30,733 INFO Projected 1 price decisions
2027-01-02 01:41:30,768 INFO Projected 1 price decisions
2027-01-02 01:41:30,793 INFO Projected 1 price decisions
2027-01-02 01:41:30,818 INFO Projected 1 price decisions
2027-01-02 01:41:30,827 INFO Projected 1 price decisions
2027-01-02 01:41:30,856 INFO Projected 1 price decisions
2027-01-02 01:41:30,874 INFO Projected 1 price decisions
2027-01-02 01:41:30,896 INFO Projected 1 price decisions
2027-01-02 01:41:30,915 INFO Projected 1 price decisions
2027-01-02 01:41:30,948 INFO Projected 1 price decisions
2027-01-02 01:41:30,975 INFO Projected 1 price decisions
2027-01-02 01:41:30,999 INFO Projected 1 price decisions
2027-01-02 01:41:31,010 INFO Projected 1 price decisions
2027-01-02 01:41:31,037 INFO Projected 1 price decisions
2027-01-02 01:41:31,052 INFO Projected 1 price decisions
2027-01-02 01:41:31,080 INFO Projected 1 price decisions
2027-01-02 01:41:31,091 INFO Projected 1 price decisions
2027-01-02 01:41:31,112 INFO Projected 1 price decisions
2027-01-02 01:41:31,128 INFO Projected 1 price decisions
2027-01-02 01:41:31,159 INFO Projected 1 price decisions
2027-01-02 01:41:31,180 INFO Projected 1 price decisions
2027-01-02 01:41:31,197 INFO Projected 1 price decisions
2027-01-02 01:41:31,221 INFO Projected 1 price decisions
2027-01-02 01:41:31,235 INFO Projected 1 price decisions
2027-01-02 01:41:31,258 INFO Projected 1 price decisions
2027-01-02 01:47:44,412 WARNING Heartbeat session expired, marking coordinator dead
2027-01-02 01:47:44,412 WARNING Marking the coordinator dead (node coordinator-1) for group pms-ui-price-history-v1: Heartbeat session expired.
2027-01-02 01:47:44,913 INFO Coordinator for group/pms-ui-price-history-v1 is BrokerMetadata(nodeId='coordinator-1', host='kafka', port=29092, rack=None)
2027-01-02 01:47:44,913 INFO Discovered coordinator coordinator-1 for group pms-ui-price-history-v1
2027-01-02 02:08:21,180 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 02:08:21,180 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:08:21,181 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:08:21,181 INFO Closing idle connection coordinator-1, last active 908962 ms ago
2027-01-02 02:08:21,181 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=coordinator-1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 02:08:21,181 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 02:08:21,181 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 02:22:05,903 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 02:22:05,903 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:22:05,903 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:22:05,904 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 02:22:05,904 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 02:38:38,740 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 02:38:38,740 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:38:38,740 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:38:38,741 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 02:38:38,741 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 02:55:10,287 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 02:55:10,287 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:55:10,287 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 02:55:10,288 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 02:55:10,288 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 03:14:05,980 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 03:14:05,981 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:14:05,981 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:14:05,982 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 03:14:05,982 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 03:30:27,909 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 03:30:27,909 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:30:27,909 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:30:27,910 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 03:30:27,910 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 03:46:00,152 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 03:46:00,152 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:46:00,152 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:46:00,153 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 03:46:00,153 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 03:53:01,195 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 03:53:01,195 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:53:01,195 WARNING Node 1 connection failed -- refreshing metadata
2027-01-02 03:53:01,195 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 03:53:01,195 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 03:53:01,195 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 04:08:29,980 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 04:08:29,980 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:08:29,981 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:08:29,981 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 04:08:29,981 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 04:25:42,971 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 04:25:42,971 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:25:42,971 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:25:42,971 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 04:25:42,971 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 04:41:34,817 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 04:41:34,817 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:41:34,817 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:41:34,818 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 04:41:34,818 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 04:54:06,238 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 04:54:06,238 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:54:06,238 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 04:54:06,239 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 04:54:06,239 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 05:09:43,356 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 05:09:43,357 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:09:43,357 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:09:43,357 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 05:09:43,357 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 05:26:43,470 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 05:26:43,470 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:26:43,470 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:26:43,470 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 05:26:43,471 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 05:44:23,552 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 05:44:23,552 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:44:23,552 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:44:23,552 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 05:44:23,552 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 05:55:11,642 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 05:55:11,642 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:55:11,642 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 05:55:11,642 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 05:55:11,642 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 06:12:35,844 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 06:12:35,844 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:12:35,844 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:12:35,844 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 06:12:35,845 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 06:29:24,516 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 06:29:24,516 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:29:24,516 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:29:24,517 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 06:29:24,517 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 06:45:52,403 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 06:45:52,403 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:45:52,403 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:45:52,403 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 06:45:52,403 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 06:56:01,678 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 06:56:01,678 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:56:01,678 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 06:56:01,678 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 06:56:01,678 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 07:12:26,889 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 07:12:26,889 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:12:26,889 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:12:26,889 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 07:12:26,890 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 07:30:39,823 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 07:30:39,823 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:30:39,824 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:30:39,825 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 07:30:39,825 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 07:47:05,996 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 07:47:05,997 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:47:05,997 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:47:05,997 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 07:47:05,997 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 07:56:57,765 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 07:56:57,765 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:56:57,765 WARNING Node 1 connection failed -- refreshing metadata
2027-01-02 07:56:57,765 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 07:56:57,766 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 07:56:57,766 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:12:56,932 INFO Closing idle connection 1, last active 899515 ms ago
2027-01-02 08:12:56,932 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 08:12:56,932 INFO Fetch to node 1 failed: Cancelled: <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>
2027-01-02 08:12:56,933 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:12:56,933 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:29:06,999 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 08:29:07,000 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:29:07,000 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:29:07,001 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:29:07,002 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:44:55,051 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 08:44:55,051 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:44:55,051 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:44:55,052 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:44:55,052 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 08:56:57,489 WARNING <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]> timed out after 305000.0 ms. Closing connection.
2027-01-02 08:56:57,489 ERROR <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:56:57,491 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 305000.0 ms
2027-01-02 08:56:57,492 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 08:56:57,492 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
exit_code=0
```


### Follow-up findings and validation outcome

**Approved producer change.** Both platform Dockerfiles now pin kafka-python 2.2.15 and fail their future build if the imported version differs or the accumulator reset method is absent. New tags are Flink `pms-platform-flink-history:0.3` and shared mirror/history `pms-platform-history:0.2`. Compose, the AWS history launcher's `--skip-build` check, runnable recovery/e2e helpers and current runbooks use those tags. The source checkout for pms-price-engine is unchanged. The earlier Flink market-weight changes were already uncommitted before this task and are preserved; the git diff above includes that prior work.

No Docker image build was performed: builds execute instructions in build containers, which would violate the strict no-container-execution scope. The stopped containers and old images still contain their previous clients. This is a source/configuration update, not a deployed fix, and the next startup must first build and inspect the new images. Changing the shared history recipe also changes the S3 writer's future client; it is not a mirror-only image.

**Offline tests.** Four new producer/compatibility checks, five existing Bronze tests, five S3/session-recovery tests and two credential-renewal tests passed: 16 tests in total. The producer regression executes the actual Sender method with a real accumulator and mocked network boundary, without starting its thread. It checks both an empty queue after an old deadline and an active in-flight batch with a still-valid deadline; the latter ensures the correction does not just disable expiry. The explicit-commit test confirms the leader_epoch field remains constructible, not that a real broker accepted a commit.

As a negative control, the empty-queue regression fails against the exact old 2.2.3 package copied from the stopped mirror: timeout remains zero. That intentional failure and `diff` exit code 1 (files differ) are expected investigation outcomes. The first dependency installation attempt used host Python 3.14 and failed because psycopg-binary 3.2.9 has no cp314 wheel. No project pins were loosened: tests were rerun in a separate Python 3.11 environment matching the mirror runtime. This does not substitute for inspecting the future Flink image's full dependency environment.

**More specific projector finding.** The installed BaseCoordinator.coordinator() can continue returning a known coordinator when its socket is disconnected but the reconnect backoff has elapsed. ensure_coordinator_ready() then returns success because it checks coordinator identity, not a fully connected socket. In the 2.2.15 heartbeat loop, the “not connected” branch only waits the retry interval; it does not request that connection. If no other operation reconnects that coordinator, the heartbeat deadline can remain zero. Foreground consumer polling then repeatedly chooses a zero network wait.

The offline probe explicitly constructs this state (known coordinator, disconnected client with zero remaining backoff, STABLE group state and overdue heartbeat). It executes the copied coordinator/heartbeat methods with mocked sockets and waits. The installed version produces zero reconnect requests; 2.2.17 produces one. Its follow-on consumer path performs roughly five thousand mock polls in 30 ms, consuming approximately 30 ms of process CPU. These timings describe the mocked probe, not the actual projector. The candidate mock reports connected immediately after maybe_connect; a real connection, authentication and group recovery would take additional work.

The exact inspected 2.2.17 coordinator diff adds `self.coordinator._client.maybe_connect(self.coordinator.coordinator_id)` to that branch. The [upstream changelog](https://github.com/dpkp/kafka-python/blob/master/docs/changelog.rst) lists coordinator reconnect with backoff from the heartbeat thread in 2.2.17 (#2695). The installed logs show heartbeat expiration at 01:47:44 UTC and an idle close of coordinator-1 at 02:08:21, followed by broker fetch reconnects but no subsequent coordinator reconnect in the inspected tail. This supports the recovery-path hypothesis, but does not prove that the stopped process had the exact simulated state or explain every earlier high-CPU sample.

**Projector proposal, still not applied.** Use a narrowly pinned 2.2.17 candidate for the projector and test coordinator loss/reconnect, group rejoin, replay after PostgreSQL commit, and idle CPU before promoting it. Prefer the upstream reconnect correction over an unconditional sleep or manually assigning partitions. Producer images stay at the approved/tested 2.2.15 baseline in this change; there is no need to change them to 2.2.17 just to investigate a group-consumer defect. Do not apply a global upgrade to the API's shared requirements as a side effect without reviewing that scope. A projector-specific dependency recipe is an option if isolation is desired.

**Remaining checks.** No improvement in real CPU usage is claimed. Built-image inspection, client-package ownership checks (the upstream lock also mentions kafka-python-ng, which shares the import namespace), Flink graph/checkpoint compatibility, broker-backed explicit commits, actual coordinator recovery and the drained >=5-minute idle acceptance remain pending a separately authorized startup. The source lock's mention of kafka-python-ng is a packaging risk to inspect, not proof that both distributions are active in the runtime. No heap, quota, heartbeat, poll-wait, reservation-frequency or business-rule settings were changed.

### 2027-01-02T09:24:20.019994+00:00

```sh
python3 /tmp/finish-pms-kafka-followup.py
```

```text

exit_code=0
```

### 2027-01-02T09:24:20.055269+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T09:24:20.091013+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```


## Authorized follow-up: projector client 2.2.17

The user approved the targeted projector update and offline validation, explicitly keeping all containers stopped. The Dockerfile now has a projector target that overrides only its client to 2.2.17 and asserts the imported version at build time. Compose selects that target under the new pms-platform-projector:0.1 tag. The default final app target inherits the unchanged 2.2.15 platform requirements, preserving API/simulator behavior. Mirror/Flink remain at their separately approved 2.2.15 baseline. No image is built in this session.

The following checks use isolated host Python environments and mocked Kafka/PostgreSQL boundaries. They do not measure real container CPU or prove actual broker/group recovery. Commands and results follow, including negative controls where the previous client is expected to fail.

### 2027-01-02T09:27:46.182053+00:00

```sh
python3 /tmp/update-pms-projector-client.py
```

```text

exit_code=0
```

### 2027-01-02T09:27:46.225817+00:00

```sh
uv venv --python 3.12 /tmp/pms-projector-client-tests
```

```text
Using CPython 3.12.13
Creating virtual environment at: /tmp/pms-projector-client-tests
Activate with: source /tmp/pms-projector-client-tests/bin/activate
exit_code=0
```

### 2027-01-02T09:27:47.393918+00:00

```sh
uv pip install --python /tmp/pms-projector-client-tests/bin/python -r requirements.txt
```

```text
Using Python 3.12.13 environment at: /tmp/pms-projector-client-tests
Resolved 22 packages in 609ms
Downloading pydantic-core (2.0MiB)
Downloading psycopg-binary (3.9MiB)
 Downloaded pydantic-core
 Downloaded psycopg-binary
Prepared 11 packages in 409ms
Installed 22 packages in 62ms
 + annotated-types==0.9.0
 + anyio==4.17.0
 + boto3==1.38.23
 + botocore==1.38.46
 + click==8.5.1
 + fastapi==0.115.12
 + h11==0.16.0
 + idna==3.22
 + jmespath==1.1.0
 + kafka-python==2.2.15
 + psycopg==3.2.9
 + psycopg-binary==3.2.9
 + pydantic==2.14.4
 + pydantic-core==2.50.5
 + python-dateutil==2.9.0.post0
 + s3transfer==0.13.1
 + six==1.17.0
 + starlette==0.46.2
 + typing-extensions==4.16.0
 + typing-inspection==0.4.5
 + urllib3==2.8.1
 + uvicorn==0.34.2
exit_code=0
```

### 2027-01-02T09:27:47.592057+00:00

```sh
uv pip install --python /tmp/pms-projector-client-tests/bin/python kafka-python==2.2.17
```

```text
Using Python 3.12.13 environment at: /tmp/pms-projector-client-tests
Resolved 1 package in 147ms
Uninstalled 1 package in 8ms
Installed 1 package in 3ms
 - kafka-python==2.2.15
 + kafka-python==2.2.17
exit_code=0
```

### 2027-01-02T09:27:47.634974+00:00

```sh
git diff -- Dockerfile
```

```text
diff --git a/Dockerfile b/Dockerfile
index 2508b2d..c542ae5 100644
--- a/Dockerfile
+++ b/Dockerfile
@@ -1,4 +1,4 @@
-FROM python:3.12-slim
+FROM python:3.12-slim AS platform
 ARG PIP_DEFAULT_TIMEOUT=120
 WORKDIR /app
 COPY requirements.txt .
@@ -7,3 +7,12 @@ COPY app ./app
 COPY db ./db
 COPY scripts ./scripts
 CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
+
+# Keep the group-consumer recovery update isolated from API/simulator clients.
+FROM platform AS projector
+RUN pip install --no-cache-dir 'kafka-python==2.2.17' && \
+    python -c "import kafka; assert kafka.__version__ == '2.2.17'"
+CMD ["python", "scripts/project_price_history.py"]
+
+# Preserve the default build used by the API and reservation simulator.
+FROM platform AS app
exit_code=0
```

### 2027-01-02T09:28:24.999582+00:00

```sh
python3 /tmp/write-projector-recovery-tests.py
```

```text

exit_code=0
```

### 2027-01-02T09:28:27.492388+00:00

```sh
/tmp/pms-projector-client-tests/bin/python -m unittest discover -s tests -p test_projector_kafka_recovery.py -v
```

```text
test_disconnected_known_coordinator_requests_reconnect_with_wait (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_disconnected_known_coordinator_requests_reconnect_with_wait) ... ok
test_healthy_idle_coordinator_waits_without_reconnect (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_healthy_idle_coordinator_waits_without_reconnect) ... ERROR
test_heartbeat_wait_resumes_after_simulated_connection_recovery (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_heartbeat_wait_resumes_after_simulated_connection_recovery) ... ERROR
test_projector_client_pin_matches_tested_version (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_projector_client_pin_matches_tested_version) ... ok
test_commit_failure_exits_after_database_write_and_closes (test_projector_kafka_recovery.ProjectionSafetyTests.test_commit_failure_exits_after_database_write_and_closes) ... ok
test_database_failure_does_not_commit_kafka_offsets (test_projector_kafka_recovery.ProjectionSafetyTests.test_database_failure_does_not_commit_kafka_offsets) ... ok
test_empty_polls_do_not_query_database_or_commit (test_projector_kafka_recovery.ProjectionSafetyTests.test_empty_polls_do_not_query_database_or_commit) ... ok
test_offsets_commit_only_after_database_transaction_exits (test_projector_kafka_recovery.ProjectionSafetyTests.test_offsets_commit_only_after_database_transaction_exits) ... 2027-01-02 10:28:27,473 INFO Projected 1 price decisions
ok

======================================================================
ERROR: test_healthy_idle_coordinator_waits_without_reconnect (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_healthy_idle_coordinator_waits_without_reconnect)
----------------------------------------------------------------------
Traceback (most recent call last):
  File "/Users/morad/Projects/pms-engine-application/tests/test_projector_kafka_recovery.py", line 64, in test_healthy_idle_coordinator_waits_without_reconnect
    self.thread._run_once()
  File "/tmp/pms-projector-client-tests/lib/python3.12/site-packages/kafka/coordinator/base.py", line 1145, in _run_once
    self.coordinator.maybe_leave_group()
    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
AttributeError: 'types.SimpleNamespace' object has no attribute 'maybe_leave_group'

======================================================================
ERROR: test_heartbeat_wait_resumes_after_simulated_connection_recovery (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_heartbeat_wait_resumes_after_simulated_connection_recovery)
----------------------------------------------------------------------
Traceback (most recent call last):
  File "/Users/morad/Projects/pms-engine-application/tests/test_projector_kafka_recovery.py", line 53, in test_heartbeat_wait_resumes_after_simulated_connection_recovery
    self.thread._run_once()
  File "/tmp/pms-projector-client-tests/lib/python3.12/site-packages/kafka/coordinator/base.py", line 1145, in _run_once
    self.coordinator.maybe_leave_group()
    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
AttributeError: 'types.SimpleNamespace' object has no attribute 'maybe_leave_group'

----------------------------------------------------------------------
Ran 8 tests in 0.014s

FAILED (errors=2)
exit_code=1
```

### 2027-01-02T09:28:27.655004+00:00

```sh
/tmp/pms-kafka-client-tests/bin/python -m unittest discover -s tests -p test_projector_kafka_recovery.py -k requests_reconnect -v
```

```text
test_disconnected_known_coordinator_requests_reconnect_with_wait (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_disconnected_known_coordinator_requests_reconnect_with_wait) ... FAIL

======================================================================
FAIL: test_disconnected_known_coordinator_requests_reconnect_with_wait (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_disconnected_known_coordinator_requests_reconnect_with_wait)
----------------------------------------------------------------------
Traceback (most recent call last):
  File "/Users/morad/Projects/pms-engine-application/tests/test_projector_kafka_recovery.py", line 44, in test_disconnected_known_coordinator_requests_reconnect_with_wait
    self.client.maybe_connect.assert_called_once_with('coordinator-1')
  File "/opt/homebrew/Cellar/python@3.11/3.11.14_2/Frameworks/Python.framework/Versions/3.11/lib/python3.11/unittest/mock.py", line 950, in assert_called_once_with
    raise AssertionError(msg)
AssertionError: Expected 'maybe_connect' to be called once. Called 0 times.

----------------------------------------------------------------------
Ran 1 test in 0.007s

FAILED (failures=1)
exit_code=1
```

The first projector test run exposed an incomplete fixture: last_poll was left at its initial negative infinity, simulating a consumer that had never polled. Two tests therefore entered the group-leave path instead of the intended healthy/recovered path. The fixture now records a current foreground poll; no application or dependency workaround was introduced. The old-client reconnect assertion failure is an intentional negative control.

### 2027-01-02T09:28:38.817695+00:00

```sh
/tmp/pms-projector-client-tests/bin/python -m unittest discover -s tests -p test_projector_kafka_recovery.py -v
```

```text
test_disconnected_known_coordinator_requests_reconnect_with_wait (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_disconnected_known_coordinator_requests_reconnect_with_wait) ... ok
test_healthy_idle_coordinator_waits_without_reconnect (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_healthy_idle_coordinator_waits_without_reconnect) ... ok
test_heartbeat_wait_resumes_after_simulated_connection_recovery (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_heartbeat_wait_resumes_after_simulated_connection_recovery) ... ok
test_projector_client_pin_matches_tested_version (test_projector_kafka_recovery.CoordinatorRecoveryTests.test_projector_client_pin_matches_tested_version) ... ok
test_commit_failure_exits_after_database_write_and_closes (test_projector_kafka_recovery.ProjectionSafetyTests.test_commit_failure_exits_after_database_write_and_closes) ... ok
test_database_failure_does_not_commit_kafka_offsets (test_projector_kafka_recovery.ProjectionSafetyTests.test_database_failure_does_not_commit_kafka_offsets) ... ok
test_empty_polls_do_not_query_database_or_commit (test_projector_kafka_recovery.ProjectionSafetyTests.test_empty_polls_do_not_query_database_or_commit) ... ok
test_offsets_commit_only_after_database_transaction_exits (test_projector_kafka_recovery.ProjectionSafetyTests.test_offsets_commit_only_after_database_transaction_exits) ... 2027-01-02 10:28:38,798 INFO Projected 1 price decisions
ok

----------------------------------------------------------------------
Ran 8 tests in 0.012s

OK
exit_code=0
```

### 2027-01-02T09:28:38.947371+00:00

```sh
/tmp/pms-kafka-client-tests/bin/python -m unittest discover -s tests -p test_kafka_client_idle.py -v
```

```text
test_active_batch_deadline_is_recomputed_after_reset (test_kafka_client_idle.KafkaClientIdleTests.test_active_batch_deadline_is_recomputed_after_reset) ... ok
test_build_pins_match_tested_client (test_kafka_client_idle.KafkaClientIdleTests.test_build_pins_match_tested_client) ... ok
test_completed_batch_expiry_does_not_force_idle_zero_wait (test_kafka_client_idle.KafkaClientIdleTests.test_completed_batch_expiry_does_not_force_idle_zero_wait) ... ok
test_explicit_offset_commit_keeps_leader_epoch (test_kafka_client_idle.KafkaClientIdleTests.test_explicit_offset_commit_keeps_leader_epoch) ... ok

----------------------------------------------------------------------
Ran 4 tests in 0.001s

OK
exit_code=0
```

### 2027-01-02T09:28:39.021981+00:00

```sh
scripts/demo-compose config --images
```

```text
pms-platform-history:0.2
localstack/localstack:3.4
pms-engine-application-kafka-connect
confluentinc/cp-kafka:7.6.1
infra-kinesis-kafka-bridge:latest
pms-platform-projector:0.1
pms-platform-flink-history:0.3
postgres:16.9
pms-platform-flink-history:0.3
pms-engine-application-api
pms-engine-application-connect-init
pms-platform-flink-history:0.3
confluentinc/cp-kafka:7.6.1
alpine:3.20
confluentinc/cp-zookeeper:7.6.1
pms-engine-application-simulator
exit_code=0
```


### Projector follow-up outcome

- Source update: the Dockerfile projector target pins kafka-python 2.2.17; compose.engine.yml selects that target and pms-platform-projector:0.1. The default app target remains based on requirements.txt with 2.2.15. Flink/mirror recipes remain unchanged by this follow-up. Neither container images nor existing stopped containers were altered.
- Eight projector tests passed using Python 3.12, matching the projector image's major/minor Python version. They exercise the actual library heartbeat method (the Thread object is constructed but never started), reconnect request plus 100 ms backoff, transition back to a 3-second heartbeat wait after a simulated connection completes, healthy-idle waiting, and the effective dependency pin.
- Mocked projection tests verify that Kafka commit occurs after the database transaction exits, a database write failure does not commit offsets, a commit failure exits and closes resources, and empty polls do not execute database queries or commits. PostgreSQL/Kafka calls and sleeps are mocked. These tests do not establish database durability, real SQL upsert semantics or broker acceptance.
- The reconnect regression fails with the previous 2.2.15 client as an intentional negative control. Four existing producer regression checks still pass in their separate 2.2.15 environment. Total successful checks rerun in this follow-up: 12.
- No sleeps, heartbeat configuration, polling logic, business behavior or offset handling in the application were changed. The correction comes from the approved client dependency.
- After promotion, a disconnected client still needs time to reconnect and may temporarily have an overdue heartbeat. The mock's healthy transition does not establish a bound on real connection recovery or prove that all zero-wait paths have disappeared. Both a real reconnect rehearsal and a drained >=5-minute idle observation remain acceptance requirements.

The earlier proposed projector change is now approved and prepared in source; earlier “not applied” statements are preserved as investigation history. No image builds, service starts, AWS calls, commit or push were performed. Runtime CPU improvement remains unmeasured.

### 2027-01-02T09:29:14.967678+00:00

```sh
python3 /tmp/finish-pms-projector-client.py
```

```text

exit_code=0
```

### 2027-01-02T09:29:15.001946+00:00

```sh
uv pip check --python /tmp/pms-projector-client-tests/bin/python
```

```text
Using Python 3.12.13 environment at: /tmp/pms-projector-client-tests
Checked 22 packages in 0.39ms
All installed packages are compatible
exit_code=0
```

### 2027-01-02T09:29:15.091401+00:00

```sh
python3 -c 'import json,subprocess; c=json.loads(subprocess.check_output(["scripts/demo-compose","config","--format","json"],text=True)); print(json.dumps({n:{"image":c["services"][n].get("image"),"build":c["services"][n].get("build")} for n in ("api","simulator","price-history-projector")},indent=2))'
```

```text
{
  "api": {
    "image": null,
    "build": {
      "context": "/Users/morad/Projects/pms-engine-application",
      "dockerfile": "Dockerfile"
    }
  },
  "simulator": {
    "image": null,
    "build": {
      "context": "/Users/morad/Projects/pms-engine-application",
      "dockerfile": "Dockerfile"
    }
  },
  "price-history-projector": {
    "image": "pms-platform-projector:0.1",
    "build": {
      "context": "/Users/morad/Projects/pms-engine-application",
      "dockerfile": "Dockerfile",
      "target": "projector"
    }
  }
}
exit_code=0
```

### 2027-01-02T09:29:15.125398+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T09:29:15.163665+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```


## Authorized controlled build/start and idle CPU acceptance

The architect authorized image builds and a staged monitored start. No synthetic traffic generator will run during the idle observation. Images are built sequentially. Memory warning remains 75%, automatic stop 80%; startup aggregate CPU stops at >=500% immediately or >=400% sustained for 15 seconds. The stricter drained-idle limit is >=150% sustained for 15 seconds. These percentages count logical cores (100% approximately one core), not all host CPU capacity. During an unsafe idle run, stop the whole project rather than only generators: the prior incident consumed CPU with generators already stopped. Preserve volumes and stop Kafka before ZooKeeper. Docker VM aggregate memory is also monitored, not just TaskManager percentages.

The architect also accepted pricing option 2: strategy changes directly trigger per-apartment recalculation using existing costs/market, without synthetic cost updates. The original public recommendation was recovered from this conversation: accept only increasing versions, keep missing/stale inputs pending, target <=30 seconds without a new cost or market event, validate duplicate/out-of-order updates, savepoint recovery and resources. The current CPU experiment precedes that change to avoid confounding the Kafka-client comparison. The reference engine repository remains read-only.

```json
{"at": "2027-01-02T10:03:29.203180+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:03:34.282787+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:03:39.361553+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 1.3, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:03:44.440162+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:03:49.520043+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 5.1, "samples_above_cpu_limit": 0, "containers": []}
```

### 2027-01-02T10:03:51.434292+00:00

```sh
docker build --progress plain -f infra/flink/Dockerfile -t pms-platform-flink-history:0.3 .
```

```text
#0 building with "desktop-linux" instance using docker driver

#1 [internal] load build definition from Dockerfile
#1 transferring dockerfile: 877B done
#1 DONE 0.0s

#2 [internal] load metadata for docker.io/library/pms-flink-pyflink:2.3.0
#2 DONE 0.0s

#3 [internal] load .dockerignore
#3 transferring context: 103B done
#3 DONE 0.0s

#4 [1/5] FROM docker.io/library/pms-flink-pyflink:2.3.0@sha256:229139a8bd67edeb215af83913593bc81f2848ad6936e0b979671c0b6c21081f
#4 resolve docker.io/library/pms-flink-pyflink:2.3.0@sha256:229139a8bd67edeb215af83913593bc81f2848ad6936e0b979671c0b6c21081f done
#4 DONE 0.0s

#5 [internal] load build context
#5 transferring context: 182B done
#5 DONE 0.0s

#6 [2/5] COPY infra/flink/patch_price_history_in_sink.py /tmp/patch_price_history.py
#6 CACHED

#7 [3/5] RUN uv pip install --python /app/.venv/bin/python 'kafka-python==2.2.15' &&     /app/.venv/bin/python -c "import kafka; from kafka.producer.record_accumulator import RecordAccumulator; assert kafka.__version__ == '2.2.15'; assert hasattr(RecordAccumulator, 'reset_next_batch_expiry_time')" &&     /app/.venv/bin/python /tmp/patch_price_history.py && rm /tmp/patch_price_history.py
#7 0.460 Resolved 1 package in 194ms
#7 0.532 Prepared 1 package in 71ms
#7 0.544 Installed 1 package in 12ms
#7 0.544  + kafka-python==2.2.15
#7 DONE 0.9s

#8 [4/5] COPY infra/flink/patch_market_window_weights.py /tmp/patch_market_weights.py
#8 DONE 0.0s

#9 [5/5] RUN /app/.venv/bin/python /tmp/patch_market_weights.py && rm /tmp/patch_market_weights.py
#9 DONE 0.1s

#10 exporting to image
#10 exporting layers 0.1s done
#10 exporting manifest sha256:28778151cac66fcfb8b53d15efe59ec9e25b45673071149b383ce1731c3e780a done
#10 exporting config sha256:69c03c145cb5dcace6f66ca7f6d5739eceb6c408f4a85b6886dddc0ca53b1d6d done
#10 exporting attestation manifest sha256:f9e32571d035e1071b5cd3840a746450538f3d1b0ba9bfb791f4ed3cd7f3d4d1 done
#10 exporting manifest list sha256:6ef7657b65b9e44872f4c50672eeac241c79e72de854951e7ac323f1fd1acbb5 done
#10 naming to docker.io/library/pms-platform-flink-history:0.3 done
#10 unpacking to docker.io/library/pms-platform-flink-history:0.3 0.0s done
#10 DONE 0.2s

View build details: docker-desktop://dashboard/build/desktop-linux/desktop-linux/qbws7hg6mw2e8knryzf7xvuhl
exit_code=0
```

```json
{"at": "2027-01-02T10:03:54.584057+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:03:59.659763+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:04.737415+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:09.816626+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:14.888493+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:19.931062+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:24.977665+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 5.3, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:30.039088+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 5.6, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:35.086682+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

### 2027-01-02T10:04:19.840653+00:00

```sh
docker build --progress plain --build-context engine=./vendor/pms-price-engine -f infra/history/Dockerfile -t pms-platform-history:0.2 .
```

```text
#0 building with "desktop-linux" instance using docker driver

#1 [internal] load build definition from Dockerfile
#1 transferring dockerfile: 953B done
#1 DONE 0.0s

#2 [context engine] load .dockerignore
#2 transferring engine: 213B done
#2 DONE 0.0s

#3 [internal] load metadata for ghcr.io/astral-sh/uv:0.11.28
#3 ...

#4 [internal] load metadata for docker.io/library/python:3.11-slim
#4 DONE 1.0s

#3 [internal] load metadata for ghcr.io/astral-sh/uv:0.11.28
#3 DONE 1.0s

#5 [internal] load .dockerignore
#5 transferring context: 103B done
#5 DONE 0.0s

#6 [internal] load build context
#6 transferring context: 751.40kB 0.0s done
#6 DONE 0.0s

#7 FROM ghcr.io/astral-sh/uv:0.11.28@sha256:0f36cb9361a3346885ca3677e3767016687b5a170c1a6b88465ec14aefec90aa
#7 resolve ghcr.io/astral-sh/uv:0.11.28@sha256:0f36cb9361a3346885ca3677e3767016687b5a170c1a6b88465ec14aefec90aa 0.0s done
#7 DONE 0.0s

#8 [stage-0 1/7] FROM docker.io/library/python:3.11-slim@sha256:460ebf263e489b10d56154d7e3f4380623a3dbbb28c1c71d49a0a9766864801d
#8 resolve docker.io/library/python:3.11-slim@sha256:460ebf263e489b10d56154d7e3f4380623a3dbbb28c1c71d49a0a9766864801d 0.0s done
#8 DONE 0.0s

#9 [context engine] load from client
#9 transferring engine: 5.90MB 0.1s done
#9 DONE 0.1s

#10 [stage-0 2/7] COPY --from=ghcr.io/astral-sh/uv:0.11.28 /uv /uvx /usr/local/bin/
#10 CACHED

#11 [stage-0 3/7] WORKDIR /app
#11 CACHED

#12 [stage-0 4/7] COPY --from=engine / /app/
#12 DONE 0.1s

#13 [stage-0 5/7] COPY infra/engine/uv.lock /app/uv.lock
#13 DONE 0.0s

#14 [stage-0 6/7] RUN uv sync --frozen --package lakehouse-consumer &&     uv pip install --python /app/.venv/bin/python 'psycopg[binary]==3.2.9' 'kafka-python==2.2.15' 'boto3==1.38.23' &&     /app/.venv/bin/python -c "import kafka; from kafka.producer.record_accumulator import RecordAccumulator; assert kafka.__version__ == '2.2.15'; assert hasattr(RecordAccumulator, 'reset_next_batch_expiry_time')"
#14 0.251 Using CPython 3.11.18 interpreter at: /usr/local/bin/python3.11
#14 0.252 Creating virtual environment at: .venv
#14 0.338    Building lakehouse-consumer @ file:///app/services/lakehouse-consumer
#14 0.339    Building shared-schemas @ file:///app/libs/shared-schemas
#14 0.339    Building common @ file:///app/libs/common
#14 0.339    Building lakehouse-shared @ file:///app/libs/lakehouse-shared
#14 0.501 Downloading ruff (9.8MiB)
#14 0.502 Downloading ast-serialize (1.2MiB)
#14 0.503 Downloading pydantic-core (2.0MiB)
#14 0.503 Downloading sqlalchemy (4.4MiB)
#14 0.505 Downloading pygments (1.2MiB)
#14 0.506 Downloading botocore (16.9MiB)
#14 0.506 Downloading mypy (13.6MiB)
#14 0.507 Downloading pyarrow (36.9MiB)
#14 0.905    Building pyiceberg==0.8.1
#14 1.069  Downloaded pygments
#14 1.069  Downloaded ast-serialize
#14 1.333  Downloaded pydantic-core
#14 1.942  Downloaded sqlalchemy
#14 2.648       Built common @ file:///app/libs/common
#14 2.648       Built lakehouse-consumer @ file:///app/services/lakehouse-consumer
#14 2.649       Built shared-schemas @ file:///app/libs/shared-schemas
#14 2.649       Built lakehouse-shared @ file:///app/libs/lakehouse-shared
#14 4.432  Downloaded ruff
#14 4.522       Built pyiceberg==0.8.1
#14 5.636  Downloaded mypy
#14 6.108  Downloaded botocore
#14 8.417  Downloaded pyarrow
#14 8.418 Prepared 54 packages in 8.14s
#14 8.478 Installed 54 packages in 59ms
#14 8.478  + annotated-types==0.8.0
#14 8.478  + ast-serialize==0.13.1
#14 8.478  + attrs==26.1.0
#14 8.478  + boto3==1.45.8
#14 8.478  + botocore==1.45.8
#14 8.478  + cachetools==5.5.2
#14 8.478  + certifi==2026.11.20
#14 8.478  + charset-normalizer==3.5.3
#14 8.478  + click==8.5.1
#14 8.478  + common==0.1.0 (from file:///app/libs/common)
#14 8.478  + fsspec==2026.9.0
#14 8.478  + idna==3.22
#14 8.478  + iniconfig==2.3.1
#14 8.478  + jmespath==1.1.0
#14 8.478  + jsonschema==4.26.0
#14 8.478  + jsonschema-specifications==2025.9.1
#14 8.478  + lakehouse-consumer==0.1.0 (from file:///app/services/lakehouse-consumer)
#14 8.478  + lakehouse-shared==0.1.0 (from file:///app/libs/lakehouse-shared)
#14 8.478  + librt==0.17.0
#14 8.478  + markdown-it-py==4.4.0
#14 8.478  + mdurl==0.1.2
#14 8.478  + mmh3==5.3.2
#14 8.478  + mypy==2.5.0
#14 8.478  + mypy-extensions==1.2.0
#14 8.478  + packaging==26.4
#14 8.478  + pathspec==1.1.1
#14 8.478  + pluggy==1.7.0
#14 8.478  + pyarrow==18.1.0
#14 8.478  + pydantic==2.14.4
#14 8.478  + pydantic-core==2.50.5
#14 8.478  + pydantic-settings==2.16.4
#14 8.478  + pygments==2.21.1
#14 8.478  + pyiceberg==0.8.1
#14 8.478  + pyparsing==3.3.4
#14 8.478  + pytest==9.2.0
#14 8.478  + pytest-asyncio==1.5.0
#14 8.478  + python-dateutil==2.9.0.post0
#14 8.478  + python-dotenv==1.2.5
#14 8.478  + referencing==0.37.0
#14 8.478  + requests==2.34.2
#14 8.478  + rich==13.9.4
#14 8.478  + rpds-py==2026.9.1
#14 8.478  + ruff==0.17.8
#14 8.478  + s3transfer==0.19.5
#14 8.478  + shared-schemas==0.1.0 (from file:///app/libs/shared-schemas)
#14 8.478  + six==1.17.0
#14 8.478  + sortedcontainers==2.4.0
#14 8.478  + sqlalchemy==2.1.10
#14 8.479  + strictyaml==1.7.3
#14 8.479  + structlog==26.1.0
#14 8.479  + tenacity==9.2.1
#14 8.479  + typing-extensions==4.16.0
#14 8.479  + typing-inspection==0.4.5
#14 8.479  + urllib3==2.8.1
#14 9.085 Resolved 11 packages in 546ms
#14 9.228 Downloading botocore (13.1MiB)
#14 9.340 Downloading psycopg-binary (4.5MiB)
#14 9.890  Downloaded psycopg-binary
#14 10.30  Downloaded botocore
#14 10.30 Prepared 6 packages in 1.21s
#14 10.32 Uninstalled 3 packages in 23ms
#14 10.36 Installed 6 packages in 38ms
#14 10.36  - boto3==1.45.8
#14 10.36  + boto3==1.38.23
#14 10.36  - botocore==1.45.8
#14 10.36  + botocore==1.38.46
#14 10.36  + kafka-python==2.2.15
#14 10.36  + psycopg==3.2.9
#14 10.36  + psycopg-binary==3.2.9
#14 10.36  - s3transfer==0.19.5
#14 10.36  + s3transfer==0.13.1
#14 DONE 11.1s

#15 [stage-0 7/7] COPY infra/history/run_postgres_catalog.py infra/history/history_checkpoint.py      infra/history/kafka_consumer.py infra/history/bronze_consumer.py      infra/history/history_recovery.py /app/pms-history/
#15 DONE 0.1s

#16 exporting to image
#16 exporting layers
#16 exporting layers 5.3s done
#16 exporting manifest sha256:b03a08cf50a6cd2a1140f1340c915fc037b169b8d63003846134c8fb3a1ddd9d 0.0s done
#16 exporting config sha256:b103a4bdf9806fe5841b3cbac206f0b25e20721a23add1de49ba693b7fbdc068 done
#16 exporting attestation manifest sha256:5153586fbbbeb953e4d91f2836b704944a0830705a92553927ceb95df31731d0 done
#16 exporting manifest list sha256:5b73a5a664d876883a2b86c62554b5a96ffa6159f180c7c1349138b752ca1a2f done
#16 naming to docker.io/library/pms-platform-history:0.2 done
#16 unpacking to docker.io/library/pms-platform-history:0.2
#16 unpacking to docker.io/library/pms-platform-history:0.2 1.5s done
#16 DONE 6.8s

View build details: docker-desktop://dashboard/build/desktop-linux/desktop-linux/qadi8h8oqms3rujd8wkt2pczo
exit_code=0
```

```json
{"at": "2027-01-02T10:04:40.160346+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 5.8, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:45.241306+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": []}
```

### 2027-01-02T10:04:45.411026+00:00

```sh
docker build --progress plain --target projector -t pms-platform-projector:0.1 .
```

```text
#0 building with "desktop-linux" instance using docker driver

#1 [internal] load build definition from Dockerfile
#1 transferring dockerfile: 689B done
#1 DONE 0.0s

#2 [internal] load metadata for docker.io/library/python:3.12-slim
#2 DONE 0.4s

#3 [internal] load .dockerignore
#3 transferring context: 103B done
#3 DONE 0.0s

#4 [platform 1/7] FROM docker.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76
#4 resolve docker.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 done
#4 DONE 0.0s

#5 [internal] load build context
#5 transferring context: 318.75kB 0.0s done
#5 DONE 0.0s

#6 [platform 2/7] WORKDIR /app
#6 CACHED

#7 [platform 4/7] RUN pip install --no-cache-dir -r requirements.txt
#7 CACHED

#8 [platform 5/7] COPY app ./app
#8 CACHED

#9 [platform 3/7] COPY requirements.txt .
#9 CACHED

#10 [platform 6/7] COPY db ./db
#10 CACHED

#11 [platform 7/7] COPY scripts ./scripts
#11 DONE 0.5s

#12 [projector 1/1] RUN pip install --no-cache-dir 'kafka-python==2.2.17' &&     python -c "import kafka; assert kafka.__version__ == '2.2.17'"
#12 0.370 Collecting kafka-python==2.2.17
#12 0.591   Downloading kafka_python-2.2.17-py2.py3-none-any.whl.metadata (10.0 kB)
#12 0.697 Downloading kafka_python-2.2.17-py2.py3-none-any.whl (310 kB)
#12 0.795 Installing collected packages: kafka-python
#12 0.795   Attempting uninstall: kafka-python
#12 0.797     Found existing installation: kafka-python 2.2.15
#12 0.806     Uninstalling kafka-python-2.2.15:
#12 0.855       Successfully uninstalled kafka-python-2.2.15
#12 0.939 Successfully installed kafka-python-2.2.17
#12 0.939 WARNING: Running pip as the 'root' user can result in broken permissions and conflicting behaviour with the system package manager, possibly rendering your system unusable. It is recommended to use a virtual environment instead: https://pip.pypa.io/warnings/venv. Use the --root-user-action option if you know what you are doing and want to suppress this warning.
#12 1.072 
#12 1.072 [notice] A new release of pip is available: 25.0.1 -> 26.3.1
#12 1.072 [notice] To update, run: pip install --upgrade pip
#12 DONE 1.2s

#13 exporting to image
#13 exporting layers 0.1s done
#13 exporting manifest sha256:18330e633687b43fdde20836acd58a2d95ad7ed344c2f6c34bb5841427cb5017 done
#13 exporting config sha256:e1d3c08917abc5f83391c6970e5da545460e9c85fd13bd2d1082bc5e87fbb380 done
#13 exporting attestation manifest sha256:d9df78738b015967a507e6f825c1f61565fd422de42ff23d3bc2be716438e4b4 done
#13 exporting manifest list sha256:c33c16cc6aee79beac7b986a84fb85fa99c6a37bc26349b52f6f070004639b44
#13 exporting manifest list sha256:c33c16cc6aee79beac7b986a84fb85fa99c6a37bc26349b52f6f070004639b44 done
#13 naming to docker.io/library/pms-platform-projector:0.1 done
#13 unpacking to docker.io/library/pms-platform-projector:0.1 0.0s done
#13 DONE 0.1s

View build details: docker-desktop://dashboard/build/desktop-linux/desktop-linux/ozvq1mymh73xx298hrqk82dux
exit_code=0
```

```json
{"at": "2027-01-02T10:04:50.320483+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 1.7, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:04:55.399166+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:05:00.477859+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 4.5, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:05:05.560448+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:05:12.648473+00:00", "phase": "startup", "cpu": 69.62, "max_memory_percent": 13.12, "docker_memory_percent": 7.2, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "152MB / 28.7kB", "CPUPerc": "69.49%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "13.12%", "MemUsage": "403MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "30.2kB / 5.21kB", "PIDs": "60"}, {"BlockIO": "79.3MB / 45.1kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.47%", "MemUsage": "116.3MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "1.99kB / 126B", "PIDs": "45"}, {"BlockIO": "41.9MB / 41kB", "CPUPerc": "0.02%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.66%", "MemUsage": "52.22MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.95kB / 126B", "PIDs": "6"}]}
```

```json
{"at": "2027-01-02T10:05:19.412182+00:00", "phase": "startup", "cpu": 31.6, "max_memory_percent": 12.03, "docker_memory_percent": 6.75, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "435MB / 1.61MB", "CPUPerc": "31.53%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "12.03%", "MemUsage": "369.7MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "30.3kB / 5.28kB", "PIDs": "66"}, {"BlockIO": "79.3MB / 45.1kB", "CPUPerc": "0.06%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.43%", "MemUsage": "113.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "1.99kB / 126B", "PIDs": "44"}, {"BlockIO": "42MB / 41kB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.66%", "MemUsage": "52.27MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.95kB / 126B", "PIDs": "6"}]}
```

### 2027-01-02T10:05:06.929746+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build --wait --wait-timeout 120 postgres zookeeper localstack
```

```text
time="2027-01-02T11:05:07+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-postgres-1 Starting 
 Container pms-engine-application-zookeeper-1 Starting 
 Container pms-engine-application-localstack-1 Starting 
 Container pms-engine-application-zookeeper-1 Started 
 Container pms-engine-application-postgres-1 Started 
 Container pms-engine-application-localstack-1 Started 
 Container pms-engine-application-zookeeper-1 Waiting 
 Container pms-engine-application-localstack-1 Waiting 
 Container pms-engine-application-postgres-1 Waiting 
 Container pms-engine-application-zookeeper-1 Healthy 
 Container pms-engine-application-postgres-1 Healthy 
 Container pms-engine-application-localstack-1 Healthy
exit_code=0
```

### 2027-01-02T10:05:25.297060+00:00

```sh
docker run --rm --network none --cpus 0.25 --memory 256m --entrypoint /app/.venv/bin/python pms-platform-flink-history:0.3 -c 'import kafka,importlib.metadata as m; from kafka.producer.record_accumulator import RecordAccumulator; print('"'"'client'"'"',kafka.__version__,'"'"'producer_reset'"'"',hasattr(RecordAccumulator,'"'"'reset_next_batch_expiry_time'"'"')); print('"'"'distributions'"'"',[(d.metadata['"'"'Name'"'"'],d.version) for d in m.distributions() if d.metadata['"'"'Name'"'"'].lower().startswith('"'"'kafka'"'"')])'
```

```text
client 2.2.15 producer_reset True
distributions [('kafka-python', '2.2.15')]
exit_code=0
```

### 2027-01-02T10:05:25.999527+00:00

```sh
docker run --rm --network none --cpus 0.25 --memory 256m --entrypoint /app/.venv/bin/python pms-platform-history:0.2 -c 'import kafka,importlib.metadata as m; from kafka.producer.record_accumulator import RecordAccumulator; print('"'"'client'"'"',kafka.__version__,'"'"'producer_reset'"'"',hasattr(RecordAccumulator,'"'"'reset_next_batch_expiry_time'"'"')); print('"'"'distributions'"'"',[(d.metadata['"'"'Name'"'"'],d.version) for d in m.distributions() if d.metadata['"'"'Name'"'"'].lower().startswith('"'"'kafka'"'"')])'
```

```text
client 2.2.15 producer_reset True
distributions [('kafka-python', '2.2.15')]
exit_code=0
```

```json
{"at": "2027-01-02T10:05:26.641146+00:00", "phase": "startup", "cpu": 2.26, "max_memory_percent": 10.82, "docker_memory_percent": 6.28, "docker_backend_cpu": 12.7, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "438MB / 2.57MB", "CPUPerc": "0.39%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.82%", "MemUsage": "332.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "30.4kB / 5.43kB", "PIDs": "62"}, {"BlockIO": "79.3MB / 143kB", "CPUPerc": "0.24%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.43%", "MemUsage": "113.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "1.99kB / 126B", "PIDs": "44"}, {"BlockIO": "42MB / 242kB", "CPUPerc": "1.63%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.66%", "MemUsage": "52.31MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.95kB / 126B", "PIDs": "6"}]}
```

### 2027-01-02T10:05:26.653114+00:00

```sh
docker run --rm --network none --cpus 0.25 --memory 256m --entrypoint python pms-platform-projector:0.1 -c 'import kafka,importlib.metadata as m; from kafka.producer.record_accumulator import RecordAccumulator; print('"'"'client'"'"',kafka.__version__,'"'"'producer_reset'"'"',hasattr(RecordAccumulator,'"'"'reset_next_batch_expiry_time'"'"')); print('"'"'distributions'"'"',[(d.metadata['"'"'Name'"'"'],d.version) for d in m.distributions() if d.metadata['"'"'Name'"'"'].lower().startswith('"'"'kafka'"'"')])'
```

```text
client 2.2.17 producer_reset True
distributions [('kafka-python', '2.2.17')]
exit_code=0
```

```json
{"at": "2027-01-02T10:05:33.768096+00:00", "phase": "startup", "cpu": 4.49, "max_memory_percent": 10.84, "docker_memory_percent": 6.29, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "438MB / 2.6MB", "CPUPerc": "4.22%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.84%", "MemUsage": "332.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "30.6kB / 5.72kB", "PIDs": "62"}, {"BlockIO": "79.3MB / 172kB", "CPUPerc": "0.21%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.43%", "MemUsage": "113.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "1.99kB / 126B", "PIDs": "44"}, {"BlockIO": "42MB / 242kB", "CPUPerc": "0.06%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.66%", "MemUsage": "52.4MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.95kB / 126B", "PIDs": "6"}]}
```

### 2027-01-02T10:05:33.816104+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build --wait --wait-timeout 120 kafka
```

```text
time="2027-01-02T11:05:33+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-1 Starting 
 Container pms-engine-application-kafka-1 Started 
 Container pms-engine-application-kafka-1 Waiting 
 Container pms-engine-application-kafka-1 Healthy
exit_code=0
```

```json
{"at": "2027-01-02T10:05:40.405391+00:00", "phase": "startup", "cpu": 29.05, "max_memory_percent": 11.78, "docker_memory_percent": 11.37, "docker_backend_cpu": 1.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "40.6MB / 803kB", "CPUPerc": "18.14%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.65%", "MemUsage": "368.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "43.4kB / 28.4kB", "PIDs": "80"}, {"BlockIO": "438MB / 2.6MB", "CPUPerc": "10.84%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.78%", "MemUsage": "361.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "31kB / 6.01kB", "PIDs": "63"}, {"BlockIO": "79.4MB / 258kB", "CPUPerc": "0.06%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.50%", "MemUsage": "119.4MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "30.4kB / 42.6kB", "PIDs": "64"}, {"BlockIO": "42MB / 242kB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.66%", "MemUsage": "52.3MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "2.12kB / 126B", "PIDs": "6"}]}
```

```json
{"at": "2027-01-02T10:05:48.499986+00:00", "phase": "startup", "cpu": 187.53, "max_memory_percent": 10.84, "docker_memory_percent": 15.46, "docker_backend_cpu": 0.7, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "40.6MB / 905kB", "CPUPerc": "1.71%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.57%", "MemUsage": "362.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "43.6kB / 28.6kB", "PIDs": "80"}, {"BlockIO": "438MB / 2.63MB", "CPUPerc": "0.21%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.84%", "MemUsage": "333MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "31.2kB / 6.28kB", "PIDs": "61"}, {"BlockIO": "79.4MB / 287kB", "CPUPerc": "0.10%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.50%", "MemUsage": "119.4MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "30.7kB / 42.7kB", "PIDs": "64"}, {"BlockIO": "42MB / 242kB", "CPUPerc": "0.03%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.66%", "MemUsage": "52.3MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "2.12kB / 126B", "PIDs": "6"}, {"BlockIO": "87.7MB / 24.5MB", "CPUPerc": "185.40%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "9.78%", "MemUsage": "300.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "736B / 84B", "PIDs": "31"}, {"BlockIO": "23.2MB / 0B", "CPUPerc": "0.08%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.74%", "MemUsage": "58.99MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "4.73kB / 3.68kB", "PIDs": "1"}]}
```

```json
{"at": "2027-01-02T10:05:55.644193+00:00", "phase": "startup", "cpu": 23.31, "max_memory_percent": 17.31, "docker_memory_percent": 18.45, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "99.6MB / 24.5MB", "CPUPerc": "1.80%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "17.31%", "MemUsage": "531.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.04kB / 126B", "PIDs": "71"}, {"BlockIO": "40.6MB / 942kB", "CPUPerc": "2.13%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.59%", "MemUsage": "364.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "44kB / 28.9kB", "PIDs": "80"}, {"BlockIO": "23.6MB / 0B", "CPUPerc": "0.23%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.77%", "MemUsage": "60.86MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "6.63kB / 4.84kB", "PIDs": "2"}, {"BlockIO": "438MB / 2.63MB", "CPUPerc": "18.96%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.85%", "MemUsage": "333.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "31.6kB / 6.57kB", "PIDs": "61"}, {"BlockIO": "79.4MB / 287kB", "CPUPerc": "0.16%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.50%", "MemUsage": "119.4MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "31.2kB / 42.9kB", "PIDs": "64"}, {"BlockIO": "44.7MB / 242kB", "CPUPerc": "0.03%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.69%", "MemUsage": "54.61MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "7.08kB / 5.75kB", "PIDs": "6"}]}
```

### 2027-01-02T10:05:46.358624+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build --wait --wait-timeout 120 api flink-jobmanager
```

```text
time="2027-01-02T11:05:46+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-jobmanager-1 Recreate 
 Container pms-engine-application-flink-jobmanager-1 Recreated 
 Container pms-engine-application-api-1 Starting 
 Container pms-engine-application-flink-jobmanager-1 Starting 
 Container pms-engine-application-flink-jobmanager-1 Started 
 Container pms-engine-application-api-1 Started 
 Container pms-engine-application-flink-jobmanager-1 Waiting 
 Container pms-engine-application-api-1 Waiting 
 Container pms-engine-application-api-1 Healthy 
 Container pms-engine-application-flink-jobmanager-1 Healthy
exit_code=0
```

### 2027-01-02T10:05:57.428360+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 find /checkpoints -name _metadata -printf '%T@ %p\n'
```

```text
1798852989.4180620030 /checkpoints/acceptance-20270102-weights-price/savepoint-fdeca0-690c4ffcc825/_metadata
1798817615.7188800110 /checkpoints/benchmark-maintenance-20270101/savepoint-cbee08-0a087015a2b4/_metadata
1798817605.1218800060 /checkpoints/benchmark-maintenance-20270101/savepoint-fdae8c-509d054a873b/_metadata
1798852991.7270620040 /checkpoints/acceptance-20270102-weights-market/savepoint-6bb691-6b407e3faeb0/_metadata
1798822939.5982920050 /checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61/_metadata
1798552203.7476510090 /checkpoints/savepoints/savepoint-6d9947-4e9efd7adcde/_metadata
1798648704.3145900130 /checkpoints/savepoints/savepoint-0093bb-d0b8e44ee142/_metadata
1798652291.5469490130 /checkpoints/savepoints/savepoint-00edb9-201af03001a6/_metadata
1798648703.5435900130 /checkpoints/savepoints/savepoint-d9061b-66a814bd8a50/_metadata
1798533950.7398550030 /checkpoints/savepoints/savepoint-19d9c4-80396a612103/_metadata
1798533692.9576430090 /checkpoints/savepoints/savepoint-da2a36-f04ae3514c51/_metadata
1798533971.2528550130 /checkpoints/savepoints/savepoint-da2a36-b4e8b5ba714f/_metadata
1798552213.6155130000 /checkpoints/savepoints/savepoint-7b2891-64d73b9653a9/_metadata
1798537251.5564140140 /checkpoints/savepoints/savepoint-19d9c4-f3c5f98072b7/_metadata
1798852532.7979580000 /checkpoints/acceptance-20270102-market/savepoint-dae20c-333bfa35964e/_metadata
1798826277.6613760000 /checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c/_metadata
1798820870.4712320100 /checkpoints/benchmark-load-20270101/savepoint-1f7bca-00555fb3b31f/_metadata
1798853794.1215010000 /checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b/_metadata
1798853792.6545010000 /checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2/_metadata
1798852531.3659380130 /checkpoints/acceptance-20270102-price/savepoint-914bfe-3ddd6981baa0/_metadata
exit_code=0
```

```json
{"at": "2027-01-02T10:06:02.763057+00:00", "phase": "startup", "cpu": 12.46, "max_memory_percent": 18.6, "docker_memory_percent": 18.96, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "113MB / 24.5MB", "CPUPerc": "1.32%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "18.60%", "MemUsage": "571.5MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.04kB / 126B", "PIDs": "74"}, {"BlockIO": "40.6MB / 995kB", "CPUPerc": "1.36%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.60%", "MemUsage": "364.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "44kB / 29kB", "PIDs": "80"}, {"BlockIO": "23.6MB / 0B", "CPUPerc": "5.64%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.77%", "MemUsage": "60.88MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "9.37kB / 7.06kB", "PIDs": "2"}, {"BlockIO": "438MB / 2.65MB", "CPUPerc": "0.40%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.85%", "MemUsage": "333.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "31.6kB / 6.62kB", "PIDs": "61"}, {"BlockIO": "79.4MB / 299kB", "CPUPerc": "0.19%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.50%", "MemUsage": "119.4MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "31.3kB / 43kB", "PIDs": "64"}, {"BlockIO": "44.7MB / 242kB", "CPUPerc": "3.55%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.69%", "MemUsage": "54.62MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "9.3kB / 8.5kB", "PIDs": "6"}]}
```

### 2027-01-02T10:06:07.359565+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build flink-taskmanager kafka-connect
```

```text
time="2027-01-02T11:06:07+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-taskmanager-1 Recreate 
 Container pms-engine-application-flink-taskmanager-1 Recreated 
 Container pms-engine-application-kafka-connect-1 Starting 
 Container pms-engine-application-flink-taskmanager-1 Starting 
 Container pms-engine-application-flink-taskmanager-1 Started 
 Container pms-engine-application-kafka-connect-1 Started
exit_code=0
```

### 2027-01-02T10:06:07.764860+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -2 --topic price-engine-payment-replay-live.v4
```

```text
price-engine-payment-replay-live.v4:0:0
exit_code=0
```

```json
{"at": "2027-01-02T10:06:09.446743+00:00", "phase": "startup", "cpu": 582.82, "max_memory_percent": 18.68, "docker_memory_percent": 22.6, "docker_backend_cpu": 1.3, "samples_above_cpu_limit": 1, "containers": [{"BlockIO": "4.1kB / 201kB", "CPUPerc": "193.88%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "1.63%", "MemUsage": "50.11MiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "824B / 84B", "PIDs": "7"}, {"BlockIO": "113MB / 24.5MB", "CPUPerc": "1.05%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "18.68%", "MemUsage": "573.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.21kB / 126B", "PIDs": "76"}, {"BlockIO": "41.2MB / 1.13MB", "CPUPerc": "210.12%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.71%", "MemUsage": "453.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "44.3kB / 29.2kB", "PIDs": "100"}, {"BlockIO": "88.7MB / 123kB", "CPUPerc": "161.43%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "1.87%", "MemUsage": "148.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "742B / 84B", "PIDs": "29"}, {"BlockIO": "23.6MB / 0B", "CPUPerc": "0.12%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.77%", "MemUsage": "60.89MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "10.9kB / 8.17kB", "PIDs": "2"}, {"BlockIO": "438MB / 2.66MB", "CPUPerc": "14.13%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.86%", "MemUsage": "333.5MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "31.8kB / 6.91kB", "PIDs": "61"}, {"BlockIO": "79.4MB / 311kB", "CPUPerc": "0.13%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.50%", "MemUsage": "119.4MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "31.6kB / 43kB", "PIDs": "64"}, {"BlockIO": "44.7MB / 242kB", "CPUPerc": "1.96%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.69%", "MemUsage": "54.65MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "10.6kB / 9.88kB", "PIDs": "6"}]}
```

AUTOMATIC STOP: CPU guard exceeded

### 2027-01-02T10:06:08.772648+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-engine-payment-replay-live.v4
```

```text
price-engine-payment-replay-live.v4:0:64
exit_code=0
```

```sh
docker stop --timeout 5 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1 pms-engine-application-kafka-connect-1 pms-engine-application-api-1
```
```text
pms-engine-application-flink-taskmanager-1
pms-engine-application-flink-jobmanager-1
pms-engine-application-kafka-connect-1
pms-engine-application-api-1
exit_code=0
```

```sh
docker stop --timeout 60 pms-engine-application-kafka-1
```
```text
pms-engine-application-kafka-1
exit_code=0
```

```sh
docker stop --timeout 20 pms-engine-application-zookeeper-1
```
```text
pms-engine-application-zookeeper-1
exit_code=0
```

```sh
docker stop --timeout 20 pms-engine-application-localstack-1
```
```text
pms-engine-application-localstack-1
exit_code=0
```

```sh
docker stop --timeout 20 pms-engine-application-postgres-1
```
```text
pms-engine-application-postgres-1
exit_code=0
```

Resource guard exited

### 2027-01-02T10:06:53.546105+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```

### 2027-01-02T10:06:53.604425+00:00

```sh
docker update --cpus 1 pms-engine-application-kafka-1 pms-engine-application-kafka-connect-1 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1
```

```text
pms-engine-application-kafka-1
pms-engine-application-kafka-connect-1
pms-engine-application-flink-taskmanager-1
pms-engine-application-flink-jobmanager-1
exit_code=0
```

### First controlled startup stopped as designed

At 10:06:09 UTC aggregate CPU reached 582.82%: Kafka 210.12%, TaskManager 193.88%, Connect 161.43%; no Flink jobs had been submitted and no generators ran. Memory was only 22.60% of the Docker VM, maximum per-container memory 18.68%. The automatic 500% guard stopped all services, with Kafka stopped before ZooKeeper; docker ps then returned empty. This is a startup overlap, not an idle-regression measurement.

For the second attempt, the existing stopped Kafka/Connect/TaskManager/JobManager containers receive temporary one-core limits and start strictly sequentially. Once settled, remove these runtime limits before measuring unthrottled idle CPU. The normal Compose configuration and memory budgets are unchanged. Keep all original safety thresholds. The first run's trip flag is preserved separately; clearing the current flag starts a new, addressed trial rather than resuming after an unexplained violation.

```json
{"at": "2027-01-02T10:06:53.696321+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 12.2, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:06:58.770123+00:00", "phase": "startup", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:07:05.856900+00:00", "phase": "startup", "cpu": 3.29, "max_memory_percent": 8.64, "docker_memory_percent": 4.54, "docker_backend_cpu": 1.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "0B / 0B", "CPUPerc": "2.76%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.64%", "MemUsage": "265.5MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.92kB / 2.11kB", "PIDs": "64"}, {"BlockIO": "0B / 32.8kB", "CPUPerc": "0.24%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "0.97%", "MemUsage": "76.93MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "1.44kB / 126B", "PIDs": "46"}, {"BlockIO": "0B / 28.7kB", "CPUPerc": "0.29%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.23%", "MemUsage": "18.18MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.47kB / 126B", "PIDs": "6"}]}
```

### 2027-01-02T10:07:00.540544+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build --wait --wait-timeout 120 postgres zookeeper localstack
```

```text
time="2027-01-02T11:07:00+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-zookeeper-1 Starting 
 Container pms-engine-application-postgres-1 Starting 
 Container pms-engine-application-localstack-1 Starting 
 Container pms-engine-application-postgres-1 Started 
 Container pms-engine-application-localstack-1 Started 
 Container pms-engine-application-zookeeper-1 Started 
 Container pms-engine-application-localstack-1 Waiting 
 Container pms-engine-application-postgres-1 Waiting 
 Container pms-engine-application-zookeeper-1 Waiting 
 Container pms-engine-application-zookeeper-1 Healthy 
 Container pms-engine-application-postgres-1 Healthy 
 Container pms-engine-application-localstack-1 Healthy
exit_code=0
```

```json
{"at": "2027-01-02T10:07:12.947263+00:00", "phase": "startup", "cpu": 34.92, "max_memory_percent": 8.6, "docker_memory_percent": 9.95, "docker_backend_cpu": 7.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "20.5kB / 745kB", "CPUPerc": "33.78%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.33%", "MemUsage": "423.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "44.3kB / 29.4kB", "PIDs": "89"}, {"BlockIO": "0B / 0B", "CPUPerc": "1.03%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.60%", "MemUsage": "264.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7.35kB / 2.44kB", "PIDs": "61"}, {"BlockIO": "0B / 119kB", "CPUPerc": "0.09%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.27MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "30.9kB / 43.5kB", "PIDs": "64"}, {"BlockIO": "0B / 28.7kB", "CPUPerc": "0.02%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.23%", "MemUsage": "18.22MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.63kB / 126B", "PIDs": "6"}]}
```

### 2027-01-02T10:07:06.345035+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build --wait --wait-timeout 120 kafka
```

```text
time="2027-01-02T11:07:06+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-1 Starting 
 Container pms-engine-application-kafka-1 Started 
 Container pms-engine-application-kafka-1 Waiting 
 Container pms-engine-application-kafka-1 Healthy
exit_code=0
```

```json
{"at": "2027-01-02T10:07:20.062579+00:00", "phase": "startup", "cpu": 55.73, "max_memory_percent": 8.6, "docker_memory_percent": 9.32, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "20.5kB / 815kB", "CPUPerc": "50.40%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.69%", "MemUsage": "372.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "44.4kB / 29.5kB", "PIDs": "71"}, {"BlockIO": "0B / 946kB", "CPUPerc": "1.98%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.60%", "MemUsage": "264.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7.51kB / 2.74kB", "PIDs": "61"}, {"BlockIO": "0B / 205kB", "CPUPerc": "0.13%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.27MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "31.1kB / 43.6kB", "PIDs": "64"}, {"BlockIO": "0B / 221kB", "CPUPerc": "3.22%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.23%", "MemUsage": "18.35MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.63kB / 126B", "PIDs": "6"}]}
```

```json
{"at": "2027-01-02T10:07:28.179190+00:00", "phase": "startup", "cpu": 106.86, "max_memory_percent": 8.61, "docker_memory_percent": 11.41, "docker_backend_cpu": 0.7, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "20.5kB / 913kB", "CPUPerc": "1.62%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.70%", "MemUsage": "372.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "44.5kB / 29.7kB", "PIDs": "71"}, {"BlockIO": "0B / 946kB", "CPUPerc": "1.02%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.61%", "MemUsage": "264.5MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7.64kB / 2.74kB", "PIDs": "61"}, {"BlockIO": "0B / 205kB", "CPUPerc": "0.13%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.27MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "31.5kB / 43.8kB", "PIDs": "64"}, {"BlockIO": "0B / 221kB", "CPUPerc": "2.55%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.23%", "MemUsage": "18.26MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "1.63kB / 126B", "PIDs": "6"}, {"BlockIO": "131kB / 131kB", "CPUPerc": "99.44%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "4.00%", "MemUsage": "122.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "516B / 84B", "PIDs": "17"}, {"BlockIO": "0B / 0B", "CPUPerc": "2.10%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.54%", "MemUsage": "42.68MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "4.73kB / 3.68kB", "PIDs": "1"}]}
```

```json
{"at": "2027-01-02T10:07:35.008669+00:00", "phase": "startup", "cpu": 7.64, "max_memory_percent": 14.87, "docker_memory_percent": 15.65, "docker_backend_cpu": 6.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "168kB / 24.5MB", "CPUPerc": "1.70%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "14.87%", "MemUsage": "456.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.04kB / 126B", "PIDs": "52"}, {"BlockIO": "20.5kB / 950kB", "CPUPerc": "1.07%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.70%", "MemUsage": "372.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "44.9kB / 30kB", "PIDs": "71"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.31%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.48MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "6.63kB / 4.84kB", "PIDs": "2"}, {"BlockIO": "0B / 963kB", "CPUPerc": "1.16%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.62%", "MemUsage": "264.7MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "8.33kB / 3.29kB", "PIDs": "60"}, {"BlockIO": "0B / 209kB", "CPUPerc": "0.15%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.28MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "32kB / 43.9kB", "PIDs": "64"}, {"BlockIO": "0B / 221kB", "CPUPerc": "3.25%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.24%", "MemUsage": "18.84MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "6.6kB / 5.75kB", "PIDs": "6"}]}
```

### 2027-01-02T10:07:26.611251+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build --wait --wait-timeout 120 api flink-jobmanager
```

```text
time="2027-01-02T11:07:26+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-jobmanager-1 Starting 
 Container pms-engine-application-api-1 Starting 
 Container pms-engine-application-flink-jobmanager-1 Started 
 Container pms-engine-application-api-1 Started 
 Container pms-engine-application-api-1 Waiting 
 Container pms-engine-application-flink-jobmanager-1 Waiting 
 Container pms-engine-application-api-1 Healthy 
 Container pms-engine-application-flink-jobmanager-1 Healthy
exit_code=0
```

### 2027-01-02T10:07:37.420253+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build kafka-connect
```

```text
time="2027-01-02T11:07:37+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-connect-1 Starting 
 Container pms-engine-application-kafka-connect-1 Started
exit_code=0
```

### 2027-01-02T10:07:41.455474+00:00

```sh
docker inspect --format '{{.Name}} cpu_nanos={{.HostConfig.NanoCpus}} memory={{.HostConfig.Memory}} running={{.State.Running}}' pms-engine-application-kafka-1 pms-engine-application-kafka-connect-1 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1
```

```text
/pms-engine-application-kafka-1 cpu_nanos=1000000000 memory=0 running=true
/pms-engine-application-kafka-connect-1 cpu_nanos=1000000000 memory=0 running=true
/pms-engine-application-flink-taskmanager-1 cpu_nanos=1000000000 memory=3221225472 running=false
/pms-engine-application-flink-jobmanager-1 cpu_nanos=1000000000 memory=3221225472 running=true
exit_code=0
```

### 2027-01-02T10:07:41.501676+00:00

```sh
docker exec pms-engine-application-kafka-connect-1 curl -sf http://localhost:8083/connectors
```

```text

exit_code=7
```

### 2027-01-02T10:07:41.669667+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc 'select consumer_name,next_offset from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"';'
```

```text
pms-price-history-bronze-v1|251004
exit_code=0
```

```json
{"at": "2027-01-02T10:07:42.117613+00:00", "phase": "startup", "cpu": 106.56, "max_memory_percent": 15.2, "docker_memory_percent": 20.73, "docker_backend_cpu": 14.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "168kB / 24.5MB", "CPUPerc": "0.71%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "15.20%", "MemUsage": "466.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.17kB / 126B", "PIDs": "54"}, {"BlockIO": "20.5kB / 1.02MB", "CPUPerc": "0.32%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.71%", "MemUsage": "373.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "45.1kB / 30.1kB", "PIDs": "71"}, {"BlockIO": "95.8MB / 123kB", "CPUPerc": "100.06%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "4.42%", "MemUsage": "350.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "872B / 126B", "PIDs": "22"}, {"BlockIO": "0B / 0B", "CPUPerc": "3.22%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.69%", "MemUsage": "54.88MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "9.35kB / 6.78kB", "PIDs": "3"}, {"BlockIO": "0B / 963kB", "CPUPerc": "0.24%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "9.54%", "MemUsage": "293.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "8.45kB / 3.59kB", "PIDs": "62"}, {"BlockIO": "0B / 209kB", "CPUPerc": "0.07%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.28MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "32.3kB / 44kB", "PIDs": "64"}, {"BlockIO": "1.4MB / 221kB", "CPUPerc": "1.94%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.26%", "MemUsage": "20.93MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "8.51kB / 7.58kB", "PIDs": "7"}]}
```

```json
{"at": "2027-01-02T10:07:49.226521+00:00", "phase": "startup", "cpu": 56.89, "max_memory_percent": 15.21, "docker_memory_percent": 21.59, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "168kB / 24.5MB", "CPUPerc": "1.62%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "15.21%", "MemUsage": "467.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.21kB / 126B", "PIDs": "57"}, {"BlockIO": "287kB / 1.05MB", "CPUPerc": "50.63%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.67%", "MemUsage": "450.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "65.4kB / 250kB", "PIDs": "90"}, {"BlockIO": "216MB / 123kB", "CPUPerc": "2.86%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "4.81%", "MemUsage": "382MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "220kB / 19.6kB", "PIDs": "40"}, {"BlockIO": "0B / 0B", "CPUPerc": "1.30%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "10.9kB / 8.17kB", "PIDs": "2"}, {"BlockIO": "0B / 979kB", "CPUPerc": "0.35%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.62%", "MemUsage": "264.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "8.49kB / 3.59kB", "PIDs": "60"}, {"BlockIO": "0B / 221kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "32.9kB / 44.7kB", "PIDs": "64"}, {"BlockIO": "1.4MB / 221kB", "CPUPerc": "0.02%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.25%", "MemUsage": "20.09MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "10.1kB / 9.88kB", "PIDs": "6"}]}
```

```json
{"at": "2027-01-02T10:07:56.371756+00:00", "phase": "startup", "cpu": 41.5, "max_memory_percent": 15.22, "docker_memory_percent": 21.09, "docker_backend_cpu": 0.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "168kB / 24.5MB", "CPUPerc": "1.17%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "15.22%", "MemUsage": "467.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.25kB / 126B", "PIDs": "57"}, {"BlockIO": "287kB / 1.16MB", "CPUPerc": "37.18%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.85%", "MemUsage": "385.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "76.8kB / 263kB", "PIDs": "73"}, {"BlockIO": "216MB / 156kB", "CPUPerc": "2.51%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.02%", "MemUsage": "398MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "454kB / 109kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.17%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.52MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "12.3kB / 9.28kB", "PIDs": "2"}, {"BlockIO": "0B / 979kB", "CPUPerc": "0.35%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.63%", "MemUsage": "265.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "8.75kB / 3.89kB", "PIDs": "60"}, {"BlockIO": "0B / 221kB", "CPUPerc": "0.08%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "33.1kB / 44.8kB", "PIDs": "64"}, {"BlockIO": "4.71MB / 246kB", "CPUPerc": "0.04%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.02MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "89kB / 232kB", "PIDs": "9"}]}
```

### 2027-01-02T10:07:57.763141+00:00

```sh
docker exec pms-engine-application-kafka-connect-1 curl --retry 20 --retry-connrefused --retry-delay 2 --max-time 3 -sf http://localhost:8083/connectors
```

```text
["pms-connector"]
exit_code=0
```

```json
{"at": "2027-01-02T10:08:02.967918+00:00", "phase": "startup", "cpu": 46.64, "max_memory_percent": 15.22, "docker_memory_percent": 21.26, "docker_backend_cpu": 0.6, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "168kB / 24.5MB", "CPUPerc": "0.97%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "15.22%", "MemUsage": "467.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "1.25kB / 126B", "PIDs": "57"}, {"BlockIO": "287kB / 1.19MB", "CPUPerc": "10.50%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.85%", "MemUsage": "385.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "82.5kB / 269kB", "PIDs": "73"}, {"BlockIO": "217MB / 156kB", "CPUPerc": "1.72%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.05%", "MemUsage": "400.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "461kB / 115kB", "PIDs": "51"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.41%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.52MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "15.1kB / 11.5kB", "PIDs": "2"}, {"BlockIO": "0B / 995kB", "CPUPerc": "27.67%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.98%", "MemUsage": "275.7MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "8.9kB / 4.08kB", "PIDs": "62"}, {"BlockIO": "0B / 221kB", "CPUPerc": "0.15%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "33.3kB / 44.9kB", "PIDs": "64"}, {"BlockIO": "4.71MB / 246kB", "CPUPerc": "0.22%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.02MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "91.7kB / 235kB", "PIDs": "9"}]}
```

### 2027-01-02T10:08:03.706077+00:00

```sh
docker exec pms-engine-application-kafka-connect-1 curl -sf http://localhost:8083/connectors/pms-connector/status
```

```text
{"name":"pms-connector","connector":{"state":"RUNNING","worker_id":"172.19.0.8:8083"},"tasks":[{"id":0,"state":"RUNNING","worker_id":"172.19.0.8:8083"}],"type":"source"}
exit_code=0
```

### 2027-01-02T10:08:03.839372+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build flink-taskmanager
```

```text
time="2027-01-02T11:08:04+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-taskmanager-1 Starting 
 Container pms-engine-application-flink-taskmanager-1 Started
exit_code=0
```

```json
{"at": "2027-01-02T10:08:10.120955+00:00", "phase": "startup", "cpu": 14.35, "max_memory_percent": 17.54, "docker_memory_percent": 28.29, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "1.7MB / 24.6MB", "CPUPerc": "2.08%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "17.54%", "MemUsage": "538.9MiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "4.38kB / 8.86kB", "PIDs": "49"}, {"BlockIO": "180kB / 24.5MB", "CPUPerc": "2.18%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "16.13%", "MemUsage": "495.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "10.1kB / 3.59kB", "PIDs": "59"}, {"BlockIO": "287kB / 1.25MB", "CPUPerc": "5.93%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.86%", "MemUsage": "385.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "89.1kB / 276kB", "PIDs": "73"}, {"BlockIO": "217MB / 172kB", "CPUPerc": "3.22%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "468kB / 121kB", "PIDs": "51"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.30%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.52MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "16.6kB / 12.6kB", "PIDs": "2"}, {"BlockIO": "0B / 995kB", "CPUPerc": "0.47%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.64%", "MemUsage": "265.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "9.11kB / 4.27kB", "PIDs": "59"}, {"BlockIO": "0B / 233kB", "CPUPerc": "0.14%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "33.6kB / 45kB", "PIDs": "64"}, {"BlockIO": "4.71MB / 246kB", "CPUPerc": "0.03%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.03MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "92.9kB / 237kB", "PIDs": "9"}]}
```

```json
{"at": "2027-01-02T10:08:17.227952+00:00", "phase": "startup", "cpu": 43.91, "max_memory_percent": 17.55, "docker_memory_percent": 28.37, "docker_backend_cpu": 0.6, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "1.7MB / 24.6MB", "CPUPerc": "1.96%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "17.55%", "MemUsage": "539.2MiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "5.55kB / 12.4kB", "PIDs": "49"}, {"BlockIO": "180kB / 24.5MB", "CPUPerc": "3.98%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "16.24%", "MemUsage": "499MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "13.7kB / 4.76kB", "PIDs": "61"}, {"BlockIO": "287kB / 1.29MB", "CPUPerc": "2.52%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.89%", "MemUsage": "387.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "95.5kB / 283kB", "PIDs": "73"}, {"BlockIO": "217MB / 172kB", "CPUPerc": "3.19%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "475kB / 128kB", "PIDs": "51"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.28%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.52MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "18kB / 13.7kB", "PIDs": "2"}, {"BlockIO": "0B / 995kB", "CPUPerc": "29.15%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.64%", "MemUsage": "265.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "9.33kB / 4.56kB", "PIDs": "59"}, {"BlockIO": "0B / 233kB", "CPUPerc": "0.30%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "33.9kB / 45.2kB", "PIDs": "64"}, {"BlockIO": "4.71MB / 246kB", "CPUPerc": "2.53%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.05MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "94.4kB / 238kB", "PIDs": "9"}]}
```

```json
{"at": "2027-01-02T10:08:23.973702+00:00", "phase": "startup", "cpu": 265.71, "max_memory_percent": 20.9, "docker_memory_percent": 33.32, "docker_backend_cpu": 2.8000000000000003, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "165MB / 467kB", "CPUPerc": "91.37%", "Container": "d5502915dc61419c0dee1917d02ead3819df46a91204fa4d6bd76c43d5cc04a5", "ID": "d5502915dc61", "MemPerc": "1.87%", "MemUsage": "148.3MiB / 7.75GiB", "Name": "pms-engine-application-flink-submit-run-9515c92d112d", "NetIO": "39.6kB / 43MB", "PIDs": "14"}, {"BlockIO": "2.32MB / 24.6MB", "CPUPerc": "94.98%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "20.75%", "MemUsage": "637.4MiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "43.5MB / 89.6kB", "PIDs": "88"}, {"BlockIO": "7.79MB / 67.5MB", "CPUPerc": "69.46%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "20.90%", "MemUsage": "642.1MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "43.1MB / 43.6MB", "PIDs": "98"}, {"BlockIO": "287kB / 1.34MB", "CPUPerc": "6.02%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "4.92%", "MemUsage": "390.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "118kB / 309kB", "PIDs": "73"}, {"BlockIO": "217MB / 188kB", "CPUPerc": "1.56%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "481kB / 134kB", "PIDs": "51"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.11%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "21kB / 15.9kB", "PIDs": "2"}, {"BlockIO": "0B / 1.02MB", "CPUPerc": "0.30%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.64%", "MemUsage": "265.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "9.58kB / 4.61kB", "PIDs": "59"}, {"BlockIO": "0B / 246kB", "CPUPerc": "0.05%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "34.2kB / 45.2kB", "PIDs": "64"}, {"BlockIO": "4.71MB / 246kB", "CPUPerc": "1.86%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.03MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "97.2kB / 241kB", "PIDs": "9"}]}
```

### 2027-01-02T10:08:17.608796+00:00

```sh
scripts/demo-compose -f /tmp/pms-controlled-submit.yml run --rm --no-deps -e FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2 -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b flink-submit
```

```text
time="2027-01-02T11:08:17+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-submit-run-9515c92d112d Creating 
 Container pms-engine-application-flink-submit-run-9515c92d112d Created 
Restoring pms-price-engine from file:/checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
crcmod package not found. This package is required if python-snappy or google-crc32c are not installed. To ensure crcmod is installed, install the tfrecord extra: pip install apache-beam[tfrecord]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "flink_job_starting", "timestamp": "2027-01-02T10:08:21.574856Z", "level": "info"}
Job has been submitted with JobID c5d7bcd01944249a3a26e8ac3918d4ce
Restoring market-pulse-job from file:/checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
crcmod package not found. This package is required if python-snappy or google-crc32c are not installed. To ensure crcmod is installed, install the tfrecord extra: pip install apache-beam[tfrecord]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "market_pulse_job_starting", "timestamp": "2027-01-02T10:08:26.571386Z", "level": "info"}
Job has been submitted with JobID 6fc5a384bcde3ecc42e6f4b48006767f
exit_code=0
```

```json
{"at": "2027-01-02T10:08:31.090762+00:00", "phase": "startup", "cpu": 110.31, "max_memory_percent": 43.8, "docker_memory_percent": 40.66, "docker_backend_cpu": 24.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "24.6MB / 83.4MB", "CPUPerc": "95.00%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "43.80%", "MemUsage": "1.314GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "86.8MB / 564kB", "PIDs": "299"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "2.56%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.31%", "MemUsage": "654.5MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.5MB / 86.7MB", "PIDs": "105"}, {"BlockIO": "455kB / 1.4MB", "CPUPerc": "11.25%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.05%", "MemUsage": "400.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "150kB / 510kB", "PIDs": "73"}, {"BlockIO": "217MB / 205kB", "CPUPerc": "0.95%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "488kB / 140kB", "PIDs": "51"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.15%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.52MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "22.4kB / 17.1kB", "PIDs": "2"}, {"BlockIO": "0B / 1.03MB", "CPUPerc": "0.24%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "8.64%", "MemUsage": "265.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "9.84kB / 4.9kB", "PIDs": "59"}, {"BlockIO": "0B / 258kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "34.4kB / 45.3kB", "PIDs": "64"}, {"BlockIO": "4.71MB / 246kB", "CPUPerc": "0.05%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.03MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "98.7kB / 243kB", "PIDs": "9"}]}
```

```json
{"at": "2027-01-02T10:08:38.180218+00:00", "phase": "startup", "cpu": 145.37, "max_memory_percent": 60.53, "docker_memory_percent": 47.73, "docker_backend_cpu": 0.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "31.4MB / 83.9MB", "CPUPerc": "39.71%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.53%", "MemUsage": "1.816GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "87.3MB / 5.07MB", "PIDs": "444"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "3.12%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "20.95%", "MemUsage": "643.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.6MB / 86.7MB", "PIDs": "105"}, {"BlockIO": "475kB / 1.44MB", "CPUPerc": "10.92%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.08%", "MemUsage": "402.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "1.25MB / 741kB", "PIDs": "73"}, {"BlockIO": "217MB / 205kB", "CPUPerc": "1.19%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.08%", "MemUsage": "403MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "495kB / 147kB", "PIDs": "51"}, {"BlockIO": "0B / 0B", "CPUPerc": "3.90%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "25.2kB / 19.3kB", "PIDs": "2"}, {"BlockIO": "647kB / 31.8MB", "CPUPerc": "86.25%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "320.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "2.65MB / 237kB", "PIDs": "63"}, {"BlockIO": "0B / 258kB", "CPUPerc": "0.04%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.3MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "34.6kB / 45.4kB", "PIDs": "64"}, {"BlockIO": "4.76MB / 246kB", "CPUPerc": "0.24%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.08MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "101kB / 246kB", "PIDs": "9"}]}
```

```json
{"at": "2027-01-02T10:08:45.009696+00:00", "phase": "startup", "cpu": 28.39, "max_memory_percent": 59.76, "docker_memory_percent": 47.54, "docker_backend_cpu": 5.8, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "31.4MB / 110MB", "CPUPerc": "14.11%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.76%", "MemUsage": "1.793GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "87.7MB / 11MB", "PIDs": "445"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.29%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "20.95%", "MemUsage": "643.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.7MB / 86.7MB", "PIDs": "105"}, {"BlockIO": "475kB / 5.41MB", "CPUPerc": "7.05%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.19%", "MemUsage": "412.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.22MB / 889kB", "PIDs": "73"}, {"BlockIO": "217MB / 221kB", "CPUPerc": "1.58%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.08%", "MemUsage": "403.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "502kB / 153kB", "PIDs": "51"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.24%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.52MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "26.5kB / 20.4kB", "PIDs": "2"}, {"BlockIO": "651kB / 73.1MB", "CPUPerc": "0.48%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.41%", "MemUsage": "319.8MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.18MB / 536kB", "PIDs": "61"}, {"BlockIO": "0B / 270kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.3MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "34.7kB / 45.5kB", "PIDs": "64"}, {"BlockIO": "4.76MB / 246kB", "CPUPerc": "3.52%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.11MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "102kB / 247kB", "PIDs": "9"}]}
```

```json
{"at": "2027-01-02T10:08:52.132636+00:00", "phase": "startup", "cpu": 77.72, "max_memory_percent": 59.66, "docker_memory_percent": 48.57, "docker_backend_cpu": 9.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "31.4MB / 110MB", "CPUPerc": "4.31%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.66%", "MemUsage": "1.79GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "87.8MB / 11.9MB", "PIDs": "444"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "0.86%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.15%", "MemUsage": "649.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.7MB / 86.7MB", "PIDs": "107"}, {"BlockIO": "475kB / 5.45MB", "CPUPerc": "68.37%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.18%", "MemUsage": "490.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.6MB / 936kB", "PIDs": "87"}, {"BlockIO": "217MB / 221kB", "CPUPerc": "3.73%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.08%", "MemUsage": "403.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "509kB / 159kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.11%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.52MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "27.9kB / 21.5kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.5MB", "CPUPerc": "0.25%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.71MB / 582kB", "PIDs": "61"}, {"BlockIO": "0B / 270kB", "CPUPerc": "0.07%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.3MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "34.9kB / 45.6kB", "PIDs": "64"}, {"BlockIO": "4.76MB / 246kB", "CPUPerc": "0.02%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.08MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "104kB / 249kB", "PIDs": "9"}]}
```

```json
{"at": "2027-01-02T10:08:59.278050+00:00", "phase": "startup", "cpu": 28.07, "max_memory_percent": 59.68, "docker_memory_percent": 47.6, "docker_backend_cpu": 5.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "31.4MB / 127MB", "CPUPerc": "10.34%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.68%", "MemUsage": "1.79GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "87.8MB / 11.9MB", "PIDs": "444"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "3.36%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.15%", "MemUsage": "649.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.7MB / 86.7MB", "PIDs": "107"}, {"BlockIO": "475kB / 5.89MB", "CPUPerc": "6.72%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.20%", "MemUsage": "413MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.63MB / 968kB", "PIDs": "73"}, {"BlockIO": "217MB / 238kB", "CPUPerc": "2.23%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "517kB / 166kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "4.47%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "30.7kB / 23.7kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.5MB", "CPUPerc": "0.34%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.71MB / 582kB", "PIDs": "61"}, {"BlockIO": "0B / 283kB", "CPUPerc": "0.37%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.31MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "35.2kB / 45.8kB", "PIDs": "64"}, {"BlockIO": "4.76MB / 246kB", "CPUPerc": "0.24%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.08MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "106kB / 252kB", "PIDs": "9"}]}
```

```json
{"at": "2027-01-02T10:09:06.407124+00:00", "phase": "startup", "cpu": 23.07, "max_memory_percent": 59.79, "docker_memory_percent": 47.65, "docker_backend_cpu": 4.5, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "31.4MB / 127MB", "CPUPerc": "6.72%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.79%", "MemUsage": "1.794GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "87.9MB / 12MB", "PIDs": "444"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.55%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.15%", "MemUsage": "649.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.7MB / 86.7MB", "PIDs": "107"}, {"BlockIO": "475kB / 5.93MB", "CPUPerc": "8.55%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.20%", "MemUsage": "412.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.65MB / 996kB", "PIDs": "73"}, {"BlockIO": "217MB / 238kB", "CPUPerc": "2.23%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "524kB / 173kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.31%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "32kB / 24.8kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.5MB", "CPUPerc": "0.41%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.71MB / 582kB", "PIDs": "61"}, {"BlockIO": "0B / 283kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.3MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "35.3kB / 45.9kB", "PIDs": "64"}, {"BlockIO": "4.76MB / 246kB", "CPUPerc": "3.18%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.16MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "108kB / 253kB", "PIDs": "9"}]}
```

### 2027-01-02T10:09:12.587425+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -sf http://localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"6fc5a384bcde3ecc42e6f4b48006767f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798884507379,"end-time":-1,"duration":45280,"state":"RUNNING","last-modification":1798884514427,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"c5d7bcd01944249a3a26e8ac3918d4ce","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798884502482,"end-time":-1,"duration":50177,"state":"RUNNING","last-modification":1798884508818,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```json
{"at": "2027-01-02T10:09:12.980904+00:00", "phase": "startup", "cpu": 20.48, "max_memory_percent": 59.77, "docker_memory_percent": 47.66, "docker_backend_cpu": 7.3999999999999995, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "31.4MB / 127MB", "CPUPerc": "7.34%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.77%", "MemUsage": "1.793GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "87.9MB / 12.1MB", "PIDs": "440"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "4.13%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.16%", "MemUsage": "650MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.8MB / 86.7MB", "PIDs": "107"}, {"BlockIO": "475kB / 5.98MB", "CPUPerc": "3.06%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.23%", "MemUsage": "414.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.68MB / 1.03MB", "PIDs": "73"}, {"BlockIO": "217MB / 254kB", "CPUPerc": "1.61%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "530kB / 179kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.20%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "33.4kB / 25.9kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "0.48%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.71MB / 582kB", "PIDs": "61"}, {"BlockIO": "0B / 295kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.3MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "35.5kB / 45.9kB", "PIDs": "64"}, {"BlockIO": "4.76MB / 246kB", "CPUPerc": "3.54%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.37%", "MemUsage": "29.08MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "109kB / 255kB", "PIDs": "9"}]}
```

### 2027-01-02T10:09:12.698275+00:00

```sh
scripts/demo-compose up -d --no-deps --no-build payment-replay-mirror price-history-projector
```

```text
time="2027-01-02T11:09:12+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-payment-replay-mirror-1 Recreate 
 Container pms-engine-application-price-history-projector-1 Recreate 
 Container pms-engine-application-price-history-projector-1 Recreated 
 Container pms-engine-application-payment-replay-mirror-1 Recreated 
 Container pms-engine-application-price-history-projector-1 Starting 
 Container pms-engine-application-payment-replay-mirror-1 Starting 
 Container pms-engine-application-price-history-projector-1 Started 
 Container pms-engine-application-payment-replay-mirror-1 Started
exit_code=0
```

### 2027-01-02T10:09:13.273070+00:00

```sh
env 'PMS_ICEBERG_CATALOG_URL=postgresql+psycopg://pms:local-demo-only@postgres:5432/pms?options=-csearch_path%3Diceberg_catalog' python3 scripts/start_aws_history.py --profile personal --bucket pms-demo-history-20261228105830889900000001 --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer --skip-build --consumer-name pms-price-history-bronze-v1 --batch-size 1500
```

```text
time="2027-01-02T11:09:13+01:00" level=warning msg="Found orphan containers (pms-engine-application-payment-replay-mirror-1, pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-run-62f5f71b6586 Creating 
 Container pms-engine-application-lakehouse-consumer-run-62f5f71b6586 Created 
2027-01-02 10:09:14,060 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 10:09:14,061 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.5', 29092)]>: Broker version identified as 2.6
2027-01-02 10:09:14,061 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 10:09:14,063 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 10:09:14,063 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 10:09:14,063 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 10:09:14,168 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
Kafka Bronze readiness OK: topic=price-decision-events.v1 partition=0 next_offset=251004
Starting history consumer with temporary credentials expiring at 2027-01-02T11:09:15+00:00
time="2027-01-02T11:09:15+01:00" level=warning msg="Found orphan containers (pms-engine-application-payment-replay-mirror-1, pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-1 Recreate 
 Container pms-engine-application-lakehouse-consumer-1 Recreated 
 Container pms-engine-application-lakehouse-consumer-1 Starting 
 Container pms-engine-application-lakehouse-consumer-1 Started
exit_code=0
```

```json
{"at": "2027-01-02T10:09:20.136531+00:00", "phase": "startup", "cpu": 17.4, "max_memory_percent": 59.87, "docker_memory_percent": 49.43, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "283kB / 0B", "CPUPerc": "0.19%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.03%", "MemUsage": "61.66MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.28MB / 14.8kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.23%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.3MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "5.81kB / 4.04kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.15%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.53%", "MemUsage": "37.2MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.29MB / 146kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 127MB", "CPUPerc": "5.94%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.87%", "MemUsage": "1.796GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "87.9MB / 12.1MB", "PIDs": "440"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.30%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.16%", "MemUsage": "650.1MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.8MB / 86.8MB", "PIDs": "107"}, {"BlockIO": "475kB / 6.07MB", "CPUPerc": "6.63%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.24%", "MemUsage": "415.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.75MB / 9.62MB", "PIDs": "73"}, {"BlockIO": "217MB / 291kB", "CPUPerc": "2.11%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "539kB / 187kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.27%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "36.9kB / 28.2kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "0.37%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.72MB / 583kB", "PIDs": "61"}, {"BlockIO": "0B / 307kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.31MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "36.3kB / 46kB", "PIDs": "64"}, {"BlockIO": "11.2MB / 250kB", "CPUPerc": "0.10%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.16MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "246kB / 285kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:09:27.291857+00:00", "phase": "startup", "cpu": 26.64, "max_memory_percent": 59.9, "docker_memory_percent": 49.47, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "283kB / 0B", "CPUPerc": "0.35%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.24%", "MemUsage": "63.3MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.29MB / 202kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.24%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.3MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "8.16kB / 6.02kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.23%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.53%", "MemUsage": "37.21MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.3MB / 149kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 127MB", "CPUPerc": "16.75%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.90%", "MemUsage": "1.797GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88MB / 12.1MB", "PIDs": "440"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.26%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.16%", "MemUsage": "650.2MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "86.8MB / 86.8MB", "PIDs": "107"}, {"BlockIO": "475kB / 6.11MB", "CPUPerc": "5.05%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.24%", "MemUsage": "416MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.78MB / 9.66MB", "PIDs": "73"}, {"BlockIO": "217MB / 291kB", "CPUPerc": "1.82%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "546kB / 193kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.29%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "38.3kB / 29.3kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "0.44%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.72MB / 583kB", "PIDs": "61"}, {"BlockIO": "0B / 307kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.32MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "36.5kB / 46.1kB", "PIDs": "64"}, {"BlockIO": "11.2MB / 250kB", "CPUPerc": "0.09%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "37.95MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "249kB / 286kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:09:34.029719+00:00", "phase": "startup", "cpu": 22.18, "max_memory_percent": 60.61, "docker_memory_percent": 49.87, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "283kB / 2.88MB", "CPUPerc": "0.31%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.24%", "MemUsage": "63.3MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.29MB / 205kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.25%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.3MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "10.2kB / 7.73kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.26%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.21MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.3MB / 152kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "5.21%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.61%", "MemUsage": "1.818GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88MB / 12.5MB", "PIDs": "443"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.27%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.51%", "MemUsage": "660.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.1MB / 86.8MB", "PIDs": "104"}, {"BlockIO": "475kB / 6.16MB", "CPUPerc": "2.75%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.24%", "MemUsage": "415.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.82MB / 9.7MB", "PIDs": "73"}, {"BlockIO": "217MB / 307kB", "CPUPerc": "1.32%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "552kB / 199kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "6.22%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.58MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "41kB / 31.5kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "0.39%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.72MB / 583kB", "PIDs": "61"}, {"BlockIO": "0B / 319kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.06%", "MemUsage": "84.32MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "36.7kB / 46.2kB", "PIDs": "64"}, {"BlockIO": "11.2MB / 442kB", "CPUPerc": "4.09%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "37.95MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "251kB / 289kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:09:41.133886+00:00", "phase": "startup", "cpu": 69.13, "max_memory_percent": 60.26, "docker_memory_percent": 50.62, "docker_backend_cpu": 15.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "283kB / 2.88MB", "CPUPerc": "0.25%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.24%", "MemUsage": "63.3MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.29MB / 207kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.30%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.3MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "12.3kB / 9.58kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.27%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.21MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.3MB / 154kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "7.47%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.26%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.1MB / 12.6MB", "PIDs": "439"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "2.54%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.52%", "MemUsage": "661.1MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.2MB / 86.8MB", "PIDs": "104"}, {"BlockIO": "475kB / 6.21MB", "CPUPerc": "52.24%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.11%", "MemUsage": "484.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.85MB / 9.74MB", "PIDs": "91"}, {"BlockIO": "217MB / 307kB", "CPUPerc": "1.51%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "559kB / 206kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.23%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "42.4kB / 32.6kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "0.61%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.72MB / 583kB", "PIDs": "60"}, {"BlockIO": "0B / 319kB", "CPUPerc": "0.47%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "36.9kB / 46.4kB", "PIDs": "64"}, {"BlockIO": "11.2MB / 442kB", "CPUPerc": "3.24%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.34MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "253kB / 291kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:09:48.289002+00:00", "phase": "startup", "cpu": 47.06, "max_memory_percent": 60.29, "docker_memory_percent": 49.77, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.25%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.37MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.3MB / 209kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.15%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.3MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "14.5kB / 11.4kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.26%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.21MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.3MB / 157kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "4.89%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.29%", "MemUsage": "1.809GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.1MB / 12.6MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "2.97%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.53%", "MemUsage": "661.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.2MB / 86.8MB", "PIDs": "104"}, {"BlockIO": "475kB / 6.3MB", "CPUPerc": "36.57%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.24%", "MemUsage": "416.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.89MB / 9.78MB", "PIDs": "73"}, {"BlockIO": "217MB / 324kB", "CPUPerc": "1.35%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.09%", "MemUsage": "403.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "566kB / 212kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.18%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "43.8kB / 33.7kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "0.34%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.42%", "MemUsage": "320.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.72MB / 583kB", "PIDs": "60"}, {"BlockIO": "0B / 332kB", "CPUPerc": "0.09%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "37.1kB / 46.5kB", "PIDs": "64"}, {"BlockIO": "11.2MB / 442kB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "37.95MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "254kB / 293kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:09:55.021310+00:00", "phase": "startup", "cpu": 27.76, "max_memory_percent": 59.91, "docker_memory_percent": 49.59, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.28%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.37MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.3MB / 210kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.17%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.3MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "16.6kB / 13.3kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.28%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.21MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.31MB / 159kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "6.28%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.91%", "MemUsage": "1.797GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.2MB / 12.7MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.29%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.53%", "MemUsage": "661.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.3MB / 86.8MB", "PIDs": "104"}, {"BlockIO": "475kB / 6.34MB", "CPUPerc": "9.32%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.25%", "MemUsage": "416.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.92MB / 9.82MB", "PIDs": "73"}, {"BlockIO": "217MB / 324kB", "CPUPerc": "1.38%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "574kB / 219kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "4.91%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.58MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "46.5kB / 35.9kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "0.33%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.43%", "MemUsage": "320.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.72MB / 584kB", "PIDs": "60"}, {"BlockIO": "0B / 332kB", "CPUPerc": "0.10%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "37.2kB / 46.5kB", "PIDs": "64"}, {"BlockIO": "11.2MB / 442kB", "CPUPerc": "3.42%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.1MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "257kB / 296kB", "PIDs": "11"}]}
```

### 2027-01-02T10:09:59.600580+00:00

```sh
docker update --cpus 0 pms-engine-application-kafka-1 pms-engine-application-kafka-connect-1 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1
```

```text
pms-engine-application-kafka-1
pms-engine-application-kafka-connect-1
pms-engine-application-flink-taskmanager-1
pms-engine-application-flink-jobmanager-1
exit_code=0
```

### 2027-01-02T10:09:59.684144+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc 'select count(*),md5(string_agg(t::text,'"'"'|'"'"' order by t::text)) from pms.payment_lines t;'
```

```text
30|db756ab0d59da3e2c745247f76d9e683
exit_code=0
```

### 2027-01-02T10:09:59.785280+00:00

```sh
docker cp /tmp/pms-warm-mirror.py pms-engine-application-payment-replay-mirror-1:/tmp/pms-warm-mirror.py
```

```text

exit_code=0
```

### 2027-01-02T10:09:59.851104+00:00

```sh
docker exec pms-engine-application-payment-replay-mirror-1 /app/.venv/bin/python /tmp/pms-warm-mirror.py
```

```text
ONE ORIGINAL EVENT REPLAYED source_offset=183 new_offset=184 payload_sha256=e447082ec64b24077091899a7e3fcb372af3040b3f31fde4a0617ba0391a4e58
exit_code=0
```

### 2027-01-02T10:10:00.236731+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc 'select count(*),md5(string_agg(t::text,'"'"'|'"'"' order by t::text)) from pms.payment_lines t;'
```

```text
30|db756ab0d59da3e2c745247f76d9e683
exit_code=0
```

```json
{"at": "2027-01-02T10:10:02.142211+00:00", "phase": "startup", "cpu": 32.24, "max_memory_percent": 59.94, "docker_memory_percent": 49.97, "docker_backend_cpu": 11.3, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.16%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.37MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.3MB / 212kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.29%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "24.1kB / 20.5kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.49%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.31MB / 162kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "7.99%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "59.94%", "MemUsage": "1.798GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.2MB / 12.7MB", "PIDs": "438"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "0.92%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.53%", "MemUsage": "661.5MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.3MB / 86.8MB", "PIDs": "104"}, {"BlockIO": "492kB / 6.39MB", "CPUPerc": "3.01%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.25%", "MemUsage": "416.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "4.96MB / 9.86MB", "PIDs": "73"}, {"BlockIO": "217MB / 340kB", "CPUPerc": "1.71%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "581kB / 226kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.18%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "47.9kB / 37.1kB", "PIDs": "2"}, {"BlockIO": "770kB / 79.6MB", "CPUPerc": "17.39%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.35%", "MemUsage": "348.6MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.72MB / 584kB", "PIDs": "62"}, {"BlockIO": "0B / 344kB", "CPUPerc": "0.10%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "37.4kB / 46.6kB", "PIDs": "64"}, {"BlockIO": "11.4MB / 442kB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.1MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "258kB / 297kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:10:09.297445+00:00", "phase": "startup", "cpu": 17.54, "max_memory_percent": 60.08, "docker_memory_percent": 49.68, "docker_backend_cpu": 2.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.27%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.37MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.48MB / 222kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.15%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "25.9kB / 22kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.29%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.21MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.5MB / 193kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "7.99%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.08%", "MemUsage": "1.803GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.2MB / 13.2MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.39%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.54%", "MemUsage": "661.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.3MB / 86.8MB", "PIDs": "104"}, {"BlockIO": "492kB / 6.43MB", "CPUPerc": "4.87%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.25%", "MemUsage": "416.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.2MB / 10.3MB", "PIDs": "73"}, {"BlockIO": "217MB / 340kB", "CPUPerc": "1.65%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "593kB / 235kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.32%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "49.3kB / 38.2kB", "PIDs": "2"}, {"BlockIO": "774kB / 82.9MB", "CPUPerc": "0.44%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.43%", "MemUsage": "320.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 607kB", "PIDs": "60"}, {"BlockIO": "0B / 344kB", "CPUPerc": "0.14%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "37.5kB / 46.7kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 651kB", "CPUPerc": "0.03%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.21MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "278kB / 314kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:10:16.454839+00:00", "phase": "startup", "cpu": 26.44, "max_memory_percent": 60.2, "docker_memory_percent": 49.8, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.26%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.49MB / 239kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.21%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "28.5kB / 24.3kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.19%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.51MB / 196kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "5.29%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.20%", "MemUsage": "1.806GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.3MB / 13.3MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.02%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.54%", "MemUsage": "661.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.3MB / 86.8MB", "PIDs": "104"}, {"BlockIO": "492kB / 6.47MB", "CPUPerc": "3.95%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.25%", "MemUsage": "416.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.23MB / 10.3MB", "PIDs": "73"}, {"BlockIO": "217MB / 340kB", "CPUPerc": "13.08%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.13%", "MemUsage": "407.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "600kB / 242kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.24%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "52kB / 40.4kB", "PIDs": "2"}, {"BlockIO": "774kB / 82.9MB", "CPUPerc": "0.25%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.43%", "MemUsage": "320.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 607kB", "PIDs": "60"}, {"BlockIO": "0B / 344kB", "CPUPerc": "0.10%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "37.7kB / 46.8kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 659kB", "CPUPerc": "1.85%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.28MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "282kB / 318kB", "PIDs": "11"}]}
```

### 2027-01-02T10:10:22.725009+00:00

```sh
docker cp /tmp/pms-kafka-idle-lag.py pms-engine-application-payment-replay-mirror-1:/tmp/pms-kafka-idle-lag.py
```

```text

exit_code=0
```

```json
{"at": "2027-01-02T10:10:22.986093+00:00", "phase": "startup", "cpu": 28.66, "max_memory_percent": 60.22, "docker_memory_percent": 50.07, "docker_backend_cpu": 4.3, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.20%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.5MB / 242kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "7.94%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.68%", "MemUsage": "53.99MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "36.5kB / 28.2kB", "PIDs": "3"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.20%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.51MB / 198kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "10.57%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.22%", "MemUsage": "1.807GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.3MB / 13.3MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 196MB", "CPUPerc": "1.61%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.55%", "MemUsage": "661.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.4MB / 86.9MB", "PIDs": "104"}, {"BlockIO": "492kB / 6.71MB", "CPUPerc": "2.60%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.26%", "MemUsage": "417.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.27MB / 10.4MB", "PIDs": "73"}, {"BlockIO": "217MB / 356kB", "CPUPerc": "1.82%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "606kB / 248kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.19%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "53.4kB / 41.5kB", "PIDs": "2"}, {"BlockIO": "774kB / 82.9MB", "CPUPerc": "0.38%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.43%", "MemUsage": "320.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 608kB", "PIDs": "60"}, {"BlockIO": "0B / 356kB", "CPUPerc": "0.17%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "37.9kB / 47kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 659kB", "CPUPerc": "2.98%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.23MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "284kB / 319kB", "PIDs": "11"}]}
```

### 2027-01-02T10:10:22.777642+00:00

```sh
docker exec pms-engine-application-payment-replay-mirror-1 /app/.venv/bin/python /tmp/pms-kafka-idle-lag.py
```

```text
{"group": "pms-payment-replay-mirror-v4", "total_committed_lag": 0, "partitions": [{"topic": "payment-events.v1", "partition": 0, "committed": 185, "end": 185, "lag": 0}]}
{"group": "pms-ui-price-history-v1", "total_committed_lag": 0, "partitions": [{"topic": "price-decision-events.v1", "partition": 0, "committed": 251769, "end": 251769, "lag": 0}]}
{"group": "pms-price-rebuild-live-v4", "total_committed_lag": 1, "partitions": [{"topic": "pricing-strategies.v1", "partition": 0, "committed": 72, "end": 72, "lag": 0}, {"topic": "apartment-market-segments.v1", "partition": 0, "committed": 74, "end": 74, "lag": 0}, {"topic": "cost-allocation-rules.v1", "partition": 0, "committed": 4, "end": 4, "lag": 0}, {"topic": "manual-overrides.v1", "partition": 0, "committed": 10, "end": 10, "lag": 0}, {"topic": "cost-definitions.v1", "partition": 0, "committed": 4, "end": 4, "lag": 0}, {"topic": "market-price-bridge.v1", "partition": 0, "committed": 468840, "end": 468840, "lag": 0}, {"topic": "price-engine-payment-replay-live.v4", "partition": 0, "committed": 64, "end": 65, "lag": 1}, {"topic": "owner-contracts.v1", "partition": 0, "committed": 60, "end": 60, "lag": 0}, {"topic": "booking-events.v1", "partition": 0, "committed": 965, "end": 965, "lag": 0}]}
{"group": "pms-market-rebuild-1", "total_committed_lag": 0, "partitions": [{"topic": "booking-events.v1", "partition": 0, "committed": 965, "end": 965, "lag": 0}, {"topic": "market-price-bridge.v1", "partition": 0, "committed": 468840, "end": 468840, "lag": 0}]}
price_history_topic_end {TopicPartition(topic='price-decision-events.v1', partition=0): 251769}
exit_code=0
```

### 2027-01-02T10:10:23.164781+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc 'select consumer_name,next_offset from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"';'
```

```text
pms-price-history-bronze-v1|251769
exit_code=0
```

### 2027-01-02T10:10:23.254616+00:00

```sh
docker logs --tail 8 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-02 10:09:15,743 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 10:09:15,744 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 10:09:15,744 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 10:09:15,744 INFO <BrokerConnection client_id=kafka-python-2.2.15, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 10:09:15,850 INFO Found credentials in environment variables.
2027-01-02 10:09:15,910 INFO Bronze consumer ready; topic=price-decision-events.v1 partition=0 next_offset=251004 batch_size=1500 bucket=pms-demo-history-20261228105830889900000001 prefix=warehouse/bronze/price-decisions
2027-01-02 10:09:21,905 INFO Bronze batch persisted; records=734 objects=1 compressed_bytes=178101 next_offset=251738 write_ms=649
2027-01-02 10:10:11,767 INFO Bronze batch persisted; records=31 objects=1 compressed_bytes=9945 next_offset=251769 write_ms=399
exit_code=0
```

```json
{"at": "2027-01-02T10:10:30.119578+00:00", "phase": "startup", "cpu": 38.67, "max_memory_percent": 60.18, "docker_memory_percent": 50.09, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.12%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.5MB / 244kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.11%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "42.3kB / 33.2kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "8.49%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.51MB / 201kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "9.72%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.18%", "MemUsage": "1.805GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.4MB / 13.6MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.84%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.63%", "MemUsage": "664.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.6MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 6.75MB", "CPUPerc": "12.34%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.60%", "MemUsage": "444.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.31MB / 10.4MB", "PIDs": "89"}, {"BlockIO": "217MB / 356kB", "CPUPerc": "1.08%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "612kB / 253kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.47%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "56.1kB / 43.7kB", "PIDs": "2"}, {"BlockIO": "774kB / 82.9MB", "CPUPerc": "0.19%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.43%", "MemUsage": "320.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 608kB", "PIDs": "60"}, {"BlockIO": "0B / 356kB", "CPUPerc": "0.08%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "38.1kB / 47.1kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 672kB", "CPUPerc": "0.23%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.24MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "286kB / 322kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:10:37.282601+00:00", "phase": "startup", "cpu": 67.77, "max_memory_percent": 60.07, "docker_memory_percent": 50.79, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.10%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.5MB / 245kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.14%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "44.4kB / 35kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.20%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.51MB / 203kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "3.74%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.07%", "MemUsage": "1.802GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.4MB / 13.7MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.68%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.70%", "MemUsage": "666.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.7MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 6.81MB", "CPUPerc": "61.19%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.31%", "MemUsage": "500.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.34MB / 10.4MB", "PIDs": "87"}, {"BlockIO": "217MB / 373kB", "CPUPerc": "1.11%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "619kB / 260kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.15%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "57.5kB / 44.8kB", "PIDs": "2"}, {"BlockIO": "774kB / 82.9MB", "CPUPerc": "0.38%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.43%", "MemUsage": "320.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 608kB", "PIDs": "60"}, {"BlockIO": "0B / 369kB", "CPUPerc": "0.07%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "38.2kB / 47.1kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.23MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "288kB / 324kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:10:43.985280+00:00", "phase": "startup", "cpu": 23.34, "max_memory_percent": 60.06, "docker_memory_percent": 49.75, "docker_backend_cpu": 0.9, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.30%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.5MB / 247kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.19%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "46.6kB / 36.9kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.24%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.52MB / 205kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "5.52%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.06%", "MemUsage": "1.802GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.5MB / 13.8MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.95%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.71%", "MemUsage": "666.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.8MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 6.89MB", "CPUPerc": "10.83%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.26%", "MemUsage": "417.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.38MB / 10.5MB", "PIDs": "73"}, {"BlockIO": "217MB / 373kB", "CPUPerc": "1.22%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "627kB / 267kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.22%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "58.9kB / 45.9kB", "PIDs": "2"}, {"BlockIO": "774kB / 82.9MB", "CPUPerc": "0.38%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.44%", "MemUsage": "320.8MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 608kB", "PIDs": "60"}, {"BlockIO": "0B / 369kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "38.4kB / 47.2kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "3.37%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.34MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "289kB / 325kB", "PIDs": "11"}]}
```

### 2027-01-02T10:10:50.654934+00:00

```sh
docker exec pms-engine-application-payment-replay-mirror-1 /app/.venv/bin/python /tmp/pms-kafka-idle-lag.py
```

```text
{"group": "pms-payment-replay-mirror-v4", "total_committed_lag": 0, "partitions": [{"topic": "payment-events.v1", "partition": 0, "committed": 185, "end": 185, "lag": 0}]}
{"group": "pms-ui-price-history-v1", "total_committed_lag": 0, "partitions": [{"topic": "price-decision-events.v1", "partition": 0, "committed": 251769, "end": 251769, "lag": 0}]}
{"group": "pms-price-rebuild-live-v4", "total_committed_lag": 0, "partitions": [{"topic": "pricing-strategies.v1", "partition": 0, "committed": 72, "end": 72, "lag": 0}, {"topic": "apartment-market-segments.v1", "partition": 0, "committed": 74, "end": 74, "lag": 0}, {"topic": "cost-allocation-rules.v1", "partition": 0, "committed": 4, "end": 4, "lag": 0}, {"topic": "manual-overrides.v1", "partition": 0, "committed": 10, "end": 10, "lag": 0}, {"topic": "cost-definitions.v1", "partition": 0, "committed": 4, "end": 4, "lag": 0}, {"topic": "market-price-bridge.v1", "partition": 0, "committed": 468840, "end": 468840, "lag": 0}, {"topic": "price-engine-payment-replay-live.v4", "partition": 0, "committed": 65, "end": 65, "lag": 0}, {"topic": "owner-contracts.v1", "partition": 0, "committed": 60, "end": 60, "lag": 0}, {"topic": "booking-events.v1", "partition": 0, "committed": 965, "end": 965, "lag": 0}]}
{"group": "pms-market-rebuild-1", "total_committed_lag": 0, "partitions": [{"topic": "booking-events.v1", "partition": 0, "committed": 965, "end": 965, "lag": 0}, {"topic": "market-price-bridge.v1", "partition": 0, "committed": 468840, "end": 468840, "lag": 0}]}
price_history_topic_end {TopicPartition(topic='price-decision-events.v1', partition=0): 251769}
exit_code=0
```

### 2027-01-02T10:10:51.055518+00:00

```sh
docker inspect --format '{{.Name}} cpu_nanos={{.HostConfig.NanoCpus}} oom={{.State.OOMKilled}} running={{.State.Running}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1 pms-engine-application-kafka-1 pms-engine-application-kafka-connect-1 pms-engine-application-price-history-projector-1 pms-engine-application-payment-replay-mirror-1
```

```text
/pms-engine-application-flink-taskmanager-1 cpu_nanos=1000000000 oom=false running=true
/pms-engine-application-flink-jobmanager-1 cpu_nanos=1000000000 oom=false running=true
/pms-engine-application-kafka-1 cpu_nanos=1000000000 oom=false running=true
/pms-engine-application-kafka-connect-1 cpu_nanos=1000000000 oom=false running=true
/pms-engine-application-price-history-projector-1 cpu_nanos=0 oom=false running=true
/pms-engine-application-payment-replay-mirror-1 cpu_nanos=0 oom=false running=true
exit_code=0
```

```json
{"at": "2027-01-02T10:10:51.089451+00:00", "phase": "startup", "cpu": 34.63, "max_memory_percent": 60.12, "docker_memory_percent": 49.78, "docker_backend_cpu": 21.3, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.29%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.5MB / 249kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "11.23%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.42MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "58.3kB / 44kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.84%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.52MB / 208kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "3.66%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.12%", "MemUsage": "1.804GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.5MB / 13.8MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.67%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.71%", "MemUsage": "666.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.8MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 6.94MB", "CPUPerc": "2.16%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.26%", "MemUsage": "417.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.42MB / 10.5MB", "PIDs": "73"}, {"BlockIO": "217MB / 389kB", "CPUPerc": "0.90%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "635kB / 274kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "4.68%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "61.6kB / 48.2kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "8.89%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.44%", "MemUsage": "320.8MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 609kB", "PIDs": "60"}, {"BlockIO": "0B / 381kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.77MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "38.5kB / 47.3kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.20%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.24MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "292kB / 329kB", "PIDs": "11"}]}
```

### Unthrottled idle window starts: 2027-01-02T10:10:51.097988+00:00

Startup CPU caps were removed (NanoCpus=0). Both jobs are RUNNING; no synthetic generators are enabled. Exactly one existing payment payload was replayed byte-for-byte to exercise the real mirror producer; its original key/timestamp were retained and all 30 PostgreSQL payment rows have identical count/checksum before and after (db756ab0d59da3e2c745247f76d9e683). This is an at-least-once delivery probe, not the rejected synthetic accounting-update solution to strategy recalculation. History advanced from 251004 to 251769 (734 startup/recovery decisions and 31 following the bounded warm-up); S3 and UI projection caught up. The previous checkpoint lag of one price-input record is checked again immediately above. Idle CPU guard now stops at >=150% sustained over three samples, retaining the 500% hard stop and 80% memory stop.

```json
{"at": "2027-01-02T10:10:58.242535+00:00", "phase": "idle", "cpu": 20.41, "max_memory_percent": 60.48, "docker_memory_percent": 49.91, "docker_backend_cpu": 6.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.29%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.51MB / 251kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.27%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "60.5kB / 45.9kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.34%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.52MB / 210kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "6.68%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.48%", "MemUsage": "1.814GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.5MB / 13.9MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "4.04%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.71%", "MemUsage": "667MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.8MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 6.98MB", "CPUPerc": "6.19%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.26%", "MemUsage": "417.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.45MB / 10.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 389kB", "CPUPerc": "1.53%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "642kB / 280kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.30%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "63kB / 49.3kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.58%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "320.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 609kB", "PIDs": "60"}, {"BlockIO": "0B / 381kB", "CPUPerc": "0.14%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.79MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "38.7kB / 47.4kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.05%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.23MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "293kB / 330kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:11:05.090040+00:00", "phase": "idle", "cpu": 17.66, "max_memory_percent": 60.49, "docker_memory_percent": 49.96, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.21%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.51MB / 253kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.38%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "62.5kB / 47.6kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.31%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.52MB / 213kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "6.34%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.49%", "MemUsage": "1.815GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.5MB / 13.9MB", "PIDs": "437"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.15%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.71%", "MemUsage": "666.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.8MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.04MB", "CPUPerc": "6.73%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.49MB / 10.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 406kB", "CPUPerc": "1.54%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "649kB / 287kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.30%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "64.4kB / 50.4kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.41%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "320.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 609kB", "PIDs": "60"}, {"BlockIO": "0B / 393kB", "CPUPerc": "0.29%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.79MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "39kB / 47.6kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.23MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "295kB / 332kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:11:12.267929+00:00", "phase": "idle", "cpu": 46.19, "max_memory_percent": 60.24, "docker_memory_percent": 49.83, "docker_backend_cpu": 0.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.28%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.51MB / 255kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.29%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "64.8kB / 49.6kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "5.78%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.52MB / 215kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "3.73%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.24%", "MemUsage": "1.807GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.6MB / 13.9MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.85%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.72%", "MemUsage": "667.1MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.8MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.07MB", "CPUPerc": "1.42%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.27%", "MemUsage": "418.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.52MB / 10.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 406kB", "CPUPerc": "0.80%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "655kB / 293kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.17%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "67.1kB / 52.6kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "32.41%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 609kB", "PIDs": "60"}, {"BlockIO": "0B / 393kB", "CPUPerc": "0.09%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "39.1kB / 47.7kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.37%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.24MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "298kB / 335kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:11:19.412275+00:00", "phase": "idle", "cpu": 17.88, "max_memory_percent": 60.24, "docker_memory_percent": 49.91, "docker_backend_cpu": 25.700000000000003, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.30%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.51MB / 257kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.31%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "67kB / 51.4kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.23%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.53MB / 218kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "6.59%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.24%", "MemUsage": "1.807GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.6MB / 14MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.15%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.72%", "MemUsage": "667.2MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.9MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.13MB", "CPUPerc": "5.39%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.35%", "MemUsage": "424.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.56MB / 10.7MB", "PIDs": "77"}, {"BlockIO": "217MB / 422kB", "CPUPerc": "1.01%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "661kB / 298kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.21%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "68.5kB / 53.7kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.31%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 609kB", "PIDs": "60"}, {"BlockIO": "0B / 406kB", "CPUPerc": "0.16%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "39.2kB / 47.7kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "2.22%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.25MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "299kB / 336kB", "PIDs": "11"}]}
```

### Idle-window precondition failed: CPU-cap removal not effective

The immediately preceding inspect output still reports NanoCpus=1000000000 for the four JVM containers despite docker update --cpus 0 returning success. Therefore the proposed 10:10:51 idle window is INVALID for an unthrottled comparison. Do not use its samples to claim the correction is effective. Revert to startup phase and explicitly correct/verify limits before beginning a new measured window. Mirror/projector already have NanoCpus=0.

### 2027-01-02T10:11:21.156517+00:00

```sh
docker update --cpus 10 pms-engine-application-kafka-1 pms-engine-application-kafka-connect-1 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1
```

```text
pms-engine-application-kafka-1
pms-engine-application-kafka-connect-1
pms-engine-application-flink-taskmanager-1
pms-engine-application-flink-jobmanager-1
exit_code=0
```

### 2027-01-02T10:11:21.231416+00:00

```sh
docker inspect --format '{{.Name}} cpu_nanos={{.HostConfig.NanoCpus}} cpu_period={{.HostConfig.CpuPeriod}} cpu_quota={{.HostConfig.CpuQuota}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1 pms-engine-application-kafka-1 pms-engine-application-kafka-connect-1
```

```text
/pms-engine-application-flink-taskmanager-1 cpu_nanos=10000000000 cpu_period=0 cpu_quota=0
/pms-engine-application-flink-jobmanager-1 cpu_nanos=10000000000 cpu_period=0 cpu_quota=0
/pms-engine-application-kafka-1 cpu_nanos=10000000000 cpu_period=0 cpu_quota=0
/pms-engine-application-kafka-connect-1 cpu_nanos=10000000000 cpu_period=0 cpu_quota=0
exit_code=0
```

### Valid full-VM-capacity idle window starts: 2027-01-02T10:11:21.272334+00:00

Explicit NanoCpus=10000000000 gives each affected JVM access to all ten CPUs available in this Docker VM. This is equivalent to unrestricted CPU capacity on this specific VM, although the configuration field is not zero. It cannot conceal the previous one-core producer/consumer loops. Mirror/projector have no CPU quotas. Guard thresholds remain unchanged. The one-core startup limit is no longer active. Recreate stopped JVM containers from normal Compose definitions after the run to remove this temporary setting rather than trusting --cpus 0.

```json
{"at": "2027-01-02T10:11:26.567939+00:00", "phase": "idle", "cpu": 88.74, "max_memory_percent": 60.25, "docker_memory_percent": 49.8, "docker_backend_cpu": 3.8000000000000003, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.28%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.52MB / 259kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "69.1kB / 53.3kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "3.48%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.53MB / 220kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 128MB", "CPUPerc": "3.26%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.25%", "MemUsage": "1.807GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.6MB / 14.1MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.07%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.64%", "MemUsage": "664.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "87.9MB / 86.9MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.2MB", "CPUPerc": "69.03%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.27%", "MemUsage": "418.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.59MB / 10.7MB", "PIDs": "73"}, {"BlockIO": "217MB / 422kB", "CPUPerc": "0.88%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.06%", "MemUsage": "401.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "669kB / 306kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.27%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "69.9kB / 54.8kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "10.00%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 609kB", "PIDs": "60"}, {"BlockIO": "0B / 406kB", "CPUPerc": "0.05%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.81MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "39.4kB / 47.8kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.20%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.23MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "301kB / 339kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:11:32.985694+00:00", "phase": "idle", "cpu": 20.71, "max_memory_percent": 60.26, "docker_memory_percent": 49.83, "docker_backend_cpu": 0.6, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.38%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.52MB / 261kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.35%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "71.1kB / 55kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "3.97%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.53MB / 223kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "6.20%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.26%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.7MB / 14.4MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.43%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.67%", "MemUsage": "665.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.2MB / 87MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.24MB", "CPUPerc": "3.18%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.27%", "MemUsage": "418.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.62MB / 10.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 422kB", "CPUPerc": "1.23%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "675kB / 312kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.23%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "72.6kB / 57.1kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.38%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 609kB", "PIDs": "60"}, {"BlockIO": "0B / 406kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.82MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "39.5kB / 47.9kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "3.25%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.25MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "303kB / 341kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:11:40.111085+00:00", "phase": "idle", "cpu": 16.68, "max_memory_percent": 60.26, "docker_memory_percent": 49.84, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.41%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.25%", "MemUsage": "63.38MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.52MB / 263kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.33%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "73.3kB / 56.8kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.41%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.53MB / 225kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "6.38%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.26%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.8MB / 14.5MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.27%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.67%", "MemUsage": "665.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.3MB / 87MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.31MB", "CPUPerc": "5.52%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.27%", "MemUsage": "418.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.66MB / 10.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 438kB", "CPUPerc": "1.59%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "682kB / 318kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.23%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "74kB / 58.2kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.37%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 610kB", "PIDs": "60"}, {"BlockIO": "0B / 418kB", "CPUPerc": "0.16%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.83MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "39.7kB / 48kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.24MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "304kB / 343kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:11:47.249986+00:00", "phase": "idle", "cpu": 23.28, "max_memory_percent": 60.26, "docker_memory_percent": 50.2, "docker_backend_cpu": 3.5, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.19%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.53MB / 269kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.15%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "75.4kB / 58.7kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.34%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.54MB / 227kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "6.33%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.26%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.8MB / 14.5MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.12%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.67%", "MemUsage": "665.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.3MB / 87MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.35MB", "CPUPerc": "2.21%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.27%", "MemUsage": "418.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.7MB / 10.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 438kB", "CPUPerc": "1.28%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "689kB / 325kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.26%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "76.8kB / 60.4kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "11.07%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.37%", "MemUsage": "349.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 610kB", "PIDs": "62"}, {"BlockIO": "0B / 418kB", "CPUPerc": "0.33%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.86MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "40kB / 48.2kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.24MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "307kB / 345kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:11:54.074558+00:00", "phase": "idle", "cpu": 19.7, "max_memory_percent": 60.27, "docker_memory_percent": 49.84, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.28%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.54MB / 271kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.15%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "77.6kB / 60.5kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "10.00%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.54MB / 230kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "4.54%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.27%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.8MB / 14.6MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.86%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.67%", "MemUsage": "665.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.3MB / 87MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.4MB", "CPUPerc": "1.97%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.27%", "MemUsage": "418.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.73MB / 10.9MB", "PIDs": "73"}, {"BlockIO": "217MB / 438kB", "CPUPerc": "1.25%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "697kB / 332kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.21%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "78.1kB / 61.5kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.34%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 610kB", "PIDs": "60"}, {"BlockIO": "0B / 430kB", "CPUPerc": "0.10%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.94MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "40.1kB / 48.3kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 680kB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.23MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "309kB / 347kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:01.205616+00:00", "phase": "idle", "cpu": 76.48, "max_memory_percent": 60.27, "docker_memory_percent": 50.83, "docker_backend_cpu": 13.9, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.28%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.54MB / 273kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.24%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "79.8kB / 62.4kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.09%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.54MB / 232kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "3.25%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.27%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.8MB / 14.6MB", "PIDs": "433"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "2.26%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.67%", "MemUsage": "665.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.3MB / 87MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.44MB", "CPUPerc": "65.77%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.25%", "MemUsage": "496.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.77MB / 10.9MB", "PIDs": "93"}, {"BlockIO": "217MB / 438kB", "CPUPerc": "0.63%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "704kB / 339kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.14%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "79.5kB / 62.6kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.34%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 610kB", "PIDs": "60"}, {"BlockIO": "0B / 430kB", "CPUPerc": "0.06%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "40.3kB / 48.3kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 684kB", "CPUPerc": "3.42%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.31MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "310kB / 349kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:08.366086+00:00", "phase": "idle", "cpu": 19.33, "max_memory_percent": 60.26, "docker_memory_percent": 49.87, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.41%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.54MB / 275kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.29%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "81.9kB / 64.2kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.28%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.54MB / 235kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "8.47%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.26%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.9MB / 14.7MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "3.70%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.73%", "MemUsage": "667.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.4MB / 87MB", "PIDs": "104"}, {"BlockIO": "492kB / 7.53MB", "CPUPerc": "2.03%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.27%", "MemUsage": "418.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.8MB / 11MB", "PIDs": "73"}, {"BlockIO": "217MB / 455kB", "CPUPerc": "1.45%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "711kB / 345kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.24%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "82.2kB / 64.8kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.32%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 610kB", "PIDs": "60"}, {"BlockIO": "0B / 430kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "40.4kB / 48.4kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 1.21MB", "CPUPerc": "2.02%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.33MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "312kB / 352kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:15.033143+00:00", "phase": "idle", "cpu": 25.68, "max_memory_percent": 60.28, "docker_memory_percent": 50.21, "docker_backend_cpu": 3.3000000000000003, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.26%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.54MB / 277kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.39%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "84.1kB / 66.1kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "5.89%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.55MB / 237kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "9.12%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.28%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.9MB / 14.7MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.24%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.68%", "MemUsage": "665.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.4MB / 87MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.57MB", "CPUPerc": "5.04%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "419MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.83MB / 11MB", "PIDs": "73"}, {"BlockIO": "217MB / 455kB", "CPUPerc": "2.47%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.07%", "MemUsage": "402.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "717kB / 351kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.27%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "83.6kB / 65.9kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.66%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.37%", "MemUsage": "349.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 611kB", "PIDs": "62"}, {"BlockIO": "0B / 430kB", "CPUPerc": "0.16%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "40.5kB / 48.5kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 1.73MB", "CPUPerc": "0.18%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.34MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "314kB / 353kB", "PIDs": "11"}]}
```

### Reproducible experiment artifacts

The exact host guard, command recorder, one-event warm-up and read-only lag probe are archived under [evidence/2027-01-02-idle-cpu](evidence/2027-01-02-idle-cpu/resource_guard.py). These are experiment artifacts with this host's paths and flags, not a production supervisor. The recorder writes command stdout/stderr and status; the guard writes each raw Docker-stats result and automatic-stop commands. The temporary submitter override contains only `services: {flink-submit: {cpus: 1.0}}`.

Measurement clarification: docker_memory_percent sums running containers' reported memory and divides by Docker VM capacity; it excludes VM/kernel/BuildKit overhead and is not a direct VM/host RAM measurement. Per-container MemPerc independently enforces the 80% limit. Nominal guard cadence is five seconds plus Docker-stats collection time; three consecutive samples span approximately 15–21 seconds, not a continuous CPU trace.

### 2027-01-02T10:12:21.928281+00:00

```sh
memory_pressure -Q
```

```text
The system has 25769803776 (1572864 pages with a page size of 16384).
System-wide memory free percentage: 50%
exit_code=0
```

### 2027-01-02T10:12:21.952628+00:00

```sh
git diff --check
```

```text

exit_code=0
```

```json
{"at": "2027-01-02T10:12:22.186098+00:00", "phase": "idle", "cpu": 18.99, "max_memory_percent": 60.27, "docker_memory_percent": 49.92, "docker_backend_cpu": 6.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.31%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.54MB / 279kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.23%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "86.2kB / 67.9kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.32%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.55MB / 239kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "5.47%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.27%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "88.9MB / 14.7MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.91%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.68%", "MemUsage": "666MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.4MB / 87MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.62MB", "CPUPerc": "1.54%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "418.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.87MB / 11MB", "PIDs": "73"}, {"BlockIO": "217MB / 455kB", "CPUPerc": "1.11%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.13%", "MemUsage": "407.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "724kB / 357kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.66%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "86.4kB / 68.2kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.39%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 611kB", "PIDs": "60"}, {"BlockIO": "0B / 442kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "40.7kB / 48.6kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 2.26MB", "CPUPerc": "2.94%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.39MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "317kB / 356kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:29.364950+00:00", "phase": "idle", "cpu": 37.11, "max_memory_percent": 60.47, "docker_memory_percent": 50.02, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.32%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.55MB / 281kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.16%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "88.4kB / 69.8kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.29%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.55MB / 242kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "16.65%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.47%", "MemUsage": "1.814GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89MB / 15MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "11.21%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.69%", "MemUsage": "666.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.7MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.66MB", "CPUPerc": "2.41%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "418.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.91MB / 11.1MB", "PIDs": "73"}, {"BlockIO": "217MB / 455kB", "CPUPerc": "1.47%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.15%", "MemUsage": "409MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "731kB / 364kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.23%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "87.7kB / 69.3kB", "PIDs": "2"}, {"BlockIO": "774kB / 83MB", "CPUPerc": "0.61%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 611kB", "PIDs": "60"}, {"BlockIO": "0B / 442kB", "CPUPerc": "0.26%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "41kB / 48.8kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 2.78MB", "CPUPerc": "3.50%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.39MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "318kB / 358kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:36.519991+00:00", "phase": "idle", "cpu": 84.39, "max_memory_percent": 60.36, "docker_memory_percent": 50.35, "docker_backend_cpu": 0.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.18%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.55MB / 283kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.10%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "90.7kB / 71.8kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "2.74%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.55MB / 244kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "2.71%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.36%", "MemUsage": "1.811GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.1MB / 15.1MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.59%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.70%", "MemUsage": "666.5MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.8MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.75MB", "CPUPerc": "66.79%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "418.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.94MB / 11.1MB", "PIDs": "73"}, {"BlockIO": "217MB / 471kB", "CPUPerc": "1.49%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.15%", "MemUsage": "409MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "737kB / 370kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.13%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "89.1kB / 70.4kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "9.54%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.37%", "MemUsage": "349.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 611kB", "PIDs": "62"}, {"BlockIO": "0B / 442kB", "CPUPerc": "0.05%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "41.1kB / 48.9kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 3.57MB", "CPUPerc": "0.07%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.64MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "320kB / 360kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:43.020429+00:00", "phase": "idle", "cpu": 16.64, "max_memory_percent": 60.38, "docker_memory_percent": 49.97, "docker_backend_cpu": 0.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.23%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.55MB / 285kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.44%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "92.7kB / 73.5kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.49%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.55MB / 247kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "6.17%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.38%", "MemUsage": "1.811GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.1MB / 15.2MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "2.11%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.64%", "MemUsage": "664.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.8MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.8MB", "CPUPerc": "4.95%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "418.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "5.97MB / 11.2MB", "PIDs": "73"}, {"BlockIO": "217MB / 471kB", "CPUPerc": "1.26%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.15%", "MemUsage": "409MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "744kB / 377kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.24%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.59MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "91.9kB / 72.6kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.43%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 611kB", "PIDs": "60"}, {"BlockIO": "0B / 442kB", "CPUPerc": "0.13%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "41.3kB / 48.9kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 4.09MB", "CPUPerc": "0.19%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.4MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "322kB / 363kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:50.164626+00:00", "phase": "idle", "cpu": 18.52, "max_memory_percent": 60.25, "docker_memory_percent": 49.94, "docker_backend_cpu": 1.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.33%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.55MB / 287kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.31%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "94.8kB / 75.3kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.36%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.22MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.56MB / 249kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "4.94%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.25%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.1MB / 15.2MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.94%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.64%", "MemUsage": "664.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.8MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.84MB", "CPUPerc": "3.23%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "419MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.01MB / 11.2MB", "PIDs": "73"}, {"BlockIO": "217MB / 471kB", "CPUPerc": "4.42%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "760kB / 387kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.25%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "93.2kB / 73.7kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.35%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 611kB", "PIDs": "60"}, {"BlockIO": "0B / 442kB", "CPUPerc": "0.13%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "84.98MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "41.4kB / 49kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 4.62MB", "CPUPerc": "3.26%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.43MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "324kB / 364kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:12:57.311930+00:00", "phase": "idle", "cpu": 21.23, "max_memory_percent": 60.26, "docker_memory_percent": 49.95, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.31%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.56MB / 289kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.54%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "97kB / 77.2kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "2.88%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.23MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.56MB / 252kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "5.59%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.26%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.1MB / 15.3MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.92%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.65%", "MemUsage": "665.1MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.8MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.89MB", "CPUPerc": "2.61%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "418.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.05MB / 11.2MB", "PIDs": "73"}, {"BlockIO": "217MB / 471kB", "CPUPerc": "1.77%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "409.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "766kB / 393kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.66%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.63MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "96kB / 75.9kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.50%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 612kB", "PIDs": "60"}, {"BlockIO": "0B / 455kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "85.26MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "41.5kB / 49.1kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 5.14MB", "CPUPerc": "0.33%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.43MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "326kB / 367kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:04.061128+00:00", "phase": "idle", "cpu": 24.66, "max_memory_percent": 60.17, "docker_memory_percent": 50.41, "docker_backend_cpu": 4.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.21%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.56MB / 291kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.21%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.34MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "99kB / 78.9kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.32%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.23MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.56MB / 254kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "4.02%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.17%", "MemUsage": "1.805GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.2MB / 15.3MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "0.88%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.00%", "MemUsage": "676MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.9MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.93MB", "CPUPerc": "1.82%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "419MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.08MB / 11.3MB", "PIDs": "73"}, {"BlockIO": "217MB / 471kB", "CPUPerc": "1.22%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "773kB / 399kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.22%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "97.4kB / 77.1kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "15.53%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.37%", "MemUsage": "349.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 612kB", "PIDs": "62"}, {"BlockIO": "0B / 455kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "85.27MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "41.7kB / 49.2kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 5.66MB", "CPUPerc": "0.12%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.45MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "328kB / 369kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:11.192352+00:00", "phase": "idle", "cpu": 85.52, "max_memory_percent": 60.37, "docker_memory_percent": 51.21, "docker_backend_cpu": 17.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.20%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.56MB / 292kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.13%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "101kB / 80.9kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.27%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.23MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.56MB / 256kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "8.56%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.37%", "MemUsage": "1.811GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.2MB / 15.4MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.27%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.01%", "MemUsage": "676MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.9MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 7.99MB", "CPUPerc": "71.91%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.36%", "MemUsage": "504.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.12MB / 11.3MB", "PIDs": "93"}, {"BlockIO": "217MB / 487kB", "CPUPerc": "0.82%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "780kB / 406kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.14%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "98.7kB / 78.2kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.22%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 612kB", "PIDs": "60"}, {"BlockIO": "0B / 455kB", "CPUPerc": "0.19%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "85.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "42kB / 49.4kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "1.81%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "330kB / 371kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:18.351639+00:00", "phase": "idle", "cpu": 23.37, "max_memory_percent": 60.25, "docker_memory_percent": 50.08, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.29%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.33%", "MemUsage": "64MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.56MB / 295kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.16%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "103kB / 82.7kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "2.81%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.23MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.57MB / 259kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "6.04%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.25%", "MemUsage": "1.807GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.2MB / 15.4MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "2.01%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.01%", "MemUsage": "676.1MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "88.9MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.06MB", "CPUPerc": "2.55%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "419MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.15MB / 11.4MB", "PIDs": "73"}, {"BlockIO": "217MB / 487kB", "CPUPerc": "1.72%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "787kB / 412kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.36%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.57MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "101kB / 80.4kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.33%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 612kB", "PIDs": "60"}, {"BlockIO": "0B / 455kB", "CPUPerc": "0.14%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "85.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "42.1kB / 49.5kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "1.96%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "331kB / 372kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:25.063774+00:00", "phase": "idle", "cpu": 16.12, "max_memory_percent": 60.26, "docker_memory_percent": 50.08, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.33%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.56MB / 296kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.39%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "105kB / 84.4kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.52%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.23MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.57MB / 261kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 129MB", "CPUPerc": "7.80%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.26%", "MemUsage": "1.808GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.3MB / 15.5MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 197MB", "CPUPerc": "1.05%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.98%", "MemUsage": "675.2MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89MB / 87.1MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.11MB", "CPUPerc": "3.55%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "419MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.19MB / 11.4MB", "PIDs": "73"}, {"BlockIO": "217MB / 487kB", "CPUPerc": "1.63%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "793kB / 418kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.31%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "103kB / 81.5kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.42%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 612kB", "PIDs": "60"}, {"BlockIO": "0B / 467kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "85.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "42.3kB / 49.5kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "334kB / 375kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:32.195131+00:00", "phase": "idle", "cpu": 23.07, "max_memory_percent": 60.33, "docker_memory_percent": 50.14, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.35%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.57MB / 298kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.35%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "108kB / 86.3kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "5.38%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.54%", "MemUsage": "37.23MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.57MB / 263kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "6.14%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.33%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.3MB / 15.8MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.11%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.05%", "MemUsage": "677.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.2MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.15MB", "CPUPerc": "3.98%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.28%", "MemUsage": "419.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.23MB / 11.4MB", "PIDs": "73"}, {"BlockIO": "217MB / 487kB", "CPUPerc": "1.53%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "800kB / 425kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.30%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "104kB / 82.6kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.48%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 613kB", "PIDs": "60"}, {"BlockIO": "0B / 467kB", "CPUPerc": "0.15%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.07%", "MemUsage": "85.29MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "42.4kB / 49.6kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "3.30%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.51MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "335kB / 377kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:39.356661+00:00", "phase": "idle", "cpu": 26.6, "max_memory_percent": 60.33, "docker_memory_percent": 50.6, "docker_backend_cpu": 5.8999999999999995, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.10%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.57MB / 301kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.39%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.36MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "110kB / 88.3kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.77%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.24MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.57MB / 266kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "4.68%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.33%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.4MB / 15.9MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "3.14%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.06%", "MemUsage": "677.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.3MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.22MB", "CPUPerc": "3.38%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.27MB / 11.5MB", "PIDs": "73"}, {"BlockIO": "217MB / 504kB", "CPUPerc": "1.00%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "807kB / 431kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.18%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "107kB / 84.8kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "12.84%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.50%", "MemUsage": "353.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 613kB", "PIDs": "62"}, {"BlockIO": "0B / 467kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.12%", "MemUsage": "88.67MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "42.6kB / 49.7kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "338kB / 380kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:46.498258+00:00", "phase": "idle", "cpu": 79.91, "max_memory_percent": 60.34, "docker_memory_percent": 50.19, "docker_backend_cpu": 5.1000000000000005, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.22%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.57MB / 302kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.21%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "112kB / 90.1kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.20%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.24MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.58MB / 269kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "3.75%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.34%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.4MB / 15.9MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "0.85%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.06%", "MemUsage": "677.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.3MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.29MB", "CPUPerc": "73.19%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.3MB / 11.5MB", "PIDs": "73"}, {"BlockIO": "217MB / 504kB", "CPUPerc": "0.85%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "814kB / 437kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.24%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "108kB / 85.9kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.32%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 613kB", "PIDs": "60"}, {"BlockIO": "0B / 467kB", "CPUPerc": "0.08%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.12%", "MemUsage": "88.67MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "42.7kB / 49.8kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "339kB / 381kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:13:53.043728+00:00", "phase": "idle", "cpu": 13.59, "max_memory_percent": 60.34, "docker_memory_percent": 50.32, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.41%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.57MB / 304kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.29%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "114kB / 91.8kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.29%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.24MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.58MB / 271kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "5.29%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.34%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.4MB / 16MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.49%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.06%", "MemUsage": "677.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.4MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.35MB", "CPUPerc": "3.42%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.29%", "MemUsage": "420.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.34MB / 11.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 504kB", "CPUPerc": "1.41%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "822kB / 444kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.29%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "110kB / 87kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.42%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 613kB", "PIDs": "60"}, {"BlockIO": "0B / 479kB", "CPUPerc": "0.28%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.62MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "43kB / 50kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "341kB / 383kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:00.196919+00:00", "phase": "idle", "cpu": 25.03, "max_memory_percent": 60.35, "docker_memory_percent": 50.68, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.24%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.58MB / 306kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.29%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "116kB / 93.7kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.30%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.25MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.58MB / 273kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "5.41%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.35%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.5MB / 16MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.20%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.06%", "MemUsage": "677.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.4MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.39MB", "CPUPerc": "2.98%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.29%", "MemUsage": "420.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.37MB / 11.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 504kB", "CPUPerc": "1.72%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "829kB / 451kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.30%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "112kB / 89.3kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "9.29%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.37%", "MemUsage": "349.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 614kB", "PIDs": "62"}, {"BlockIO": "0B / 479kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.62MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "43.1kB / 50.1kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "3.18%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.77MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "344kB / 386kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:07.363418+00:00", "phase": "idle", "cpu": 23.1, "max_memory_percent": 60.35, "docker_memory_percent": 50.32, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.29%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.58MB / 308kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.32%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "118kB / 95.5kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "4.82%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.25MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.58MB / 276kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "5.80%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.35%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.5MB / 16.1MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.07%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.06%", "MemUsage": "677.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.4MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.43MB", "CPUPerc": "8.48%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.29%", "MemUsage": "420.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.4MB / 11.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 520kB", "CPUPerc": "1.37%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "836kB / 457kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.29%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "114kB / 90.4kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.49%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 614kB", "PIDs": "60"}, {"BlockIO": "0B / 479kB", "CPUPerc": "0.17%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.62MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "43.3kB / 50.1kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "345kB / 388kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:14.060878+00:00", "phase": "idle", "cpu": 42.02, "max_memory_percent": 60.35, "docker_memory_percent": 50.34, "docker_backend_cpu": 6.3, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.20%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.58MB / 310kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.28%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "121kB / 97.6kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.09%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.25MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.59MB / 278kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "2.87%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.35%", "MemUsage": "1.811GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.5MB / 16.1MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "0.75%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.07%", "MemUsage": "677.8MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.5MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.49MB", "CPUPerc": "1.15%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.29%", "MemUsage": "420.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.44MB / 11.7MB", "PIDs": "73"}, {"BlockIO": "217MB / 520kB", "CPUPerc": "0.73%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "842kB / 463kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "3.55%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "117kB / 92.6kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "32.15%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 614kB", "PIDs": "60"}, {"BlockIO": "0B / 479kB", "CPUPerc": "0.07%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.65MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "43.4kB / 50.2kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.18%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "347kB / 391kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:21.199962+00:00", "phase": "idle", "cpu": 82.05, "max_memory_percent": 60.35, "docker_memory_percent": 51.32, "docker_backend_cpu": 13.9, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.21%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.58MB / 312kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "123kB / 99.4kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.20%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.25MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.59MB / 281kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "3.72%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.35%", "MemUsage": "1.811GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.6MB / 16.2MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.00%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.07%", "MemUsage": "677.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.5MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.53MB", "CPUPerc": "72.78%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.27%", "MemUsage": "498MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.48MB / 11.7MB", "PIDs": "93"}, {"BlockIO": "217MB / 520kB", "CPUPerc": "1.21%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "849kB / 470kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.17%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "118kB / 93.7kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.1MB", "CPUPerc": "0.31%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 614kB", "PIDs": "60"}, {"BlockIO": "0B / 479kB", "CPUPerc": "0.17%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.65MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "43.6kB / 50.3kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "2.06%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.82MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "349kB / 392kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:28.357904+00:00", "phase": "idle", "cpu": 15.86, "max_memory_percent": 60.77, "docker_memory_percent": 50.5, "docker_backend_cpu": 2.9000000000000004, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.30%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.59MB / 315kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.36%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "125kB / 101kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "1.44%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.25MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.59MB / 283kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "5.29%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.77%", "MemUsage": "1.823GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.6MB / 16.2MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.47%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.07%", "MemUsage": "677.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.5MB / 87.2MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.62MB", "CPUPerc": "2.03%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.51MB / 11.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 520kB", "CPUPerc": "1.37%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "856kB / 476kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.25%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "119kB / 94.8kB", "PIDs": "2"}, {"BlockIO": "774kB / 83.2MB", "CPUPerc": "0.44%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.45%", "MemUsage": "321.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 614kB", "PIDs": "60"}, {"BlockIO": "0B / 492kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.65MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "43.7kB / 50.4kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "2.79%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.65MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "350kB / 394kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:35.086855+00:00", "phase": "idle", "cpu": 26.85, "max_memory_percent": 60.79, "docker_memory_percent": 50.73, "docker_backend_cpu": 6.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.16%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.59MB / 316kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.28%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "127kB / 103kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.30%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.26MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.59MB / 286kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "9.06%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.79%", "MemUsage": "1.824GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.7MB / 16.6MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "6.05%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.65%", "MemUsage": "665.2MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.8MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.66MB", "CPUPerc": "2.21%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.55MB / 11.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 520kB", "CPUPerc": "1.70%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "862kB / 482kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.23%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "122kB / 97kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "6.66%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.43%", "MemUsage": "351.1MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 615kB", "PIDs": "64"}, {"BlockIO": "0B / 492kB", "CPUPerc": "0.20%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.65MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "44kB / 50.6kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "353kB / 397kB", "PIDs": "11"}]}
```

### 2027-01-02T10:14:40.111401+00:00

```sh
python3 /tmp/pms-summarize-idle.py
```

```text
{
  "window_start": "2027-01-02 10:11:21.272334+00:00",
  "window_end": "2027-01-02 10:14:40.137972+00:00",
  "elapsed_seconds": 198.9,
  "samples": 28,
  "containers": {
    "pms-engine-application-api-1": {
      "samples": 28,
      "cpu_min": 0.13,
      "cpu_mean": 0.92,
      "cpu_max": 5.66,
      "memory_percent_max": 0.56,
      "last_memory_usage": "44.54MiB / 7.75GiB"
    },
    "pms-engine-application-flink-jobmanager-1": {
      "samples": 28,
      "cpu_min": 0.59,
      "cpu_mean": 1.89,
      "cpu_max": 11.21,
      "memory_percent_max": 22.07,
      "last_memory_usage": "665.2MiB / 3GiB"
    },
    "pms-engine-application-flink-taskmanager-1": {
      "samples": 28,
      "cpu_min": 2.71,
      "cpu_mean": 5.98,
      "cpu_max": 16.65,
      "memory_percent_max": 60.79,
      "last_memory_usage": "1.824GiB / 3GiB"
    },
    "pms-engine-application-kafka-1": {
      "samples": 28,
      "cpu_min": 1.15,
      "cpu_mean": 17.49,
      "cpu_max": 73.19,
      "memory_percent_max": 6.36,
      "last_memory_usage": "420.5MiB / 7.75GiB"
    },
    "pms-engine-application-kafka-connect-1": {
      "samples": 28,
      "cpu_min": 0.63,
      "cpu_mean": 1.45,
      "cpu_max": 4.42,
      "memory_percent_max": 5.17,
      "last_memory_usage": "410.1MiB / 7.75GiB"
    },
    "pms-engine-application-lakehouse-consumer-1": {
      "samples": 28,
      "cpu_min": 0.1,
      "cpu_mean": 0.27,
      "cpu_max": 0.41,
      "memory_percent_max": 8.33,
      "last_memory_usage": "63.75MiB / 768MiB"
    },
    "pms-engine-application-localstack-1": {
      "samples": 28,
      "cpu_min": 0.22,
      "cpu_mean": 4.11,
      "cpu_max": 32.15,
      "memory_percent_max": 11.5,
      "last_memory_usage": "351.1MiB / 3GiB"
    },
    "pms-engine-application-payment-replay-mirror-1": {
      "samples": 28,
      "cpu_min": 0.1,
      "cpu_mean": 0.28,
      "cpu_max": 0.54,
      "memory_percent_max": 0.36,
      "last_memory_usage": "28.35MiB / 7.75GiB"
    },
    "pms-engine-application-postgres-1": {
      "samples": 28,
      "cpu_min": 0.0,
      "cpu_mean": 1.24,
      "cpu_max": 3.5,
      "memory_percent_max": 0.49,
      "last_memory_usage": "38.48MiB / 7.75GiB"
    },
    "pms-engine-application-price-history-projector-1": {
      "samples": 28,
      "cpu_min": 0.09,
      "cpu_mean": 1.76,
      "cpu_max": 10.0,
      "memory_percent_max": 14.55,
      "last_memory_usage": "37.26MiB / 256MiB"
    },
    "pms-engine-application-zookeeper-1": {
      "samples": 28,
      "cpu_min": 0.05,
      "cpu_mean": 0.14,
      "cpu_max": 0.33,
      "memory_percent_max": 1.24,
      "last_memory_usage": "98.65MiB / 7.75GiB"
    }
  },
  "sample_span_seconds": 188.5,
  "total_cpu": {
    "min": 13.59,
    "mean": 35.54,
    "max": 88.74
  },
  "max_running_container_memory_over_vm_percent": 51.32
}
exit_code=0
```

```json
{"at": "2027-01-02T10:14:42.227572+00:00", "phase": "idle", "cpu": 11.84, "max_memory_percent": 60.56, "docker_memory_percent": 50.28, "docker_backend_cpu": 16.3, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.35%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.59MB / 318kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "129kB / 105kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.29%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.55%", "MemUsage": "37.26MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.59MB / 288kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "5.06%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.56%", "MemUsage": "1.817GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.7MB / 16.6MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.16%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.65%", "MemUsage": "665.2MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.8MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.72MB", "CPUPerc": "2.41%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.58MB / 11.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 537kB", "CPUPerc": "1.34%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "869kB / 489kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.28%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "123kB / 98.2kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.61%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.51%", "MemUsage": "322.8MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "6.99MB / 615kB", "PIDs": "62"}, {"BlockIO": "0B / 492kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.65MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "44.1kB / 50.7kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "354kB / 399kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:49.397643+00:00", "phase": "idle", "cpu": 44.22, "max_memory_percent": 60.56, "docker_memory_percent": 50.3, "docker_backend_cpu": 3.7, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.08%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.59MB / 320kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.20%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "132kB / 107kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "1.15%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.26MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.6MB / 291kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "2.79%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.56%", "MemUsage": "1.817GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.7MB / 16.7MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.61%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.66%", "MemUsage": "665.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.9MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.76MB", "CPUPerc": "2.45%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.62MB / 11.9MB", "PIDs": "73"}, {"BlockIO": "217MB / 537kB", "CPUPerc": "0.76%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "876kB / 495kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.27%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "125kB / 99.3kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "33.05%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.54%", "MemUsage": "323.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 615kB", "PIDs": "62"}, {"BlockIO": "0B / 492kB", "CPUPerc": "0.09%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "44.3kB / 50.8kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "1.77%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "357kB / 401kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:14:56.568561+00:00", "phase": "idle", "cpu": 77.67, "max_memory_percent": 60.56, "docker_memory_percent": 50.31, "docker_backend_cpu": 0.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.17%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.59MB / 322kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.25%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "134kB / 109kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.24%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.26MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.6MB / 293kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "3.27%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.56%", "MemUsage": "1.817GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.8MB / 16.7MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "0.70%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.69%", "MemUsage": "666.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.9MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.86MB", "CPUPerc": "71.01%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.65MB / 11.9MB", "PIDs": "73"}, {"BlockIO": "217MB / 537kB", "CPUPerc": "1.49%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "884kB / 502kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.15%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "128kB / 101kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.30%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.54%", "MemUsage": "323.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 615kB", "PIDs": "62"}, {"BlockIO": "0B / 504kB", "CPUPerc": "0.09%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "44.4kB / 50.8kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "358kB / 403kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:03.033598+00:00", "phase": "idle", "cpu": 18.18, "max_memory_percent": 60.56, "docker_memory_percent": 50.68, "docker_backend_cpu": 7.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.34%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.6MB / 324kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.33%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "136kB / 111kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.39%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.27MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.6MB / 295kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "5.70%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.56%", "MemUsage": "1.817GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.8MB / 16.8MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "4.27%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.70%", "MemUsage": "666.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "89.9MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.9MB", "CPUPerc": "3.92%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.69MB / 12MB", "PIDs": "73"}, {"BlockIO": "217MB / 537kB", "CPUPerc": "1.55%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "891kB / 509kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.24%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "129kB / 103kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "1.23%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.47%", "MemUsage": "352.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 615kB", "PIDs": "64"}, {"BlockIO": "0B / 504kB", "CPUPerc": "0.20%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "44.6kB / 50.9kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.49MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "360kB / 405kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:10.182460+00:00", "phase": "idle", "cpu": 16.67, "max_memory_percent": 60.56, "docker_memory_percent": 50.34, "docker_backend_cpu": 1.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.23%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.6MB / 326kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.30%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "138kB / 112kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.49%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.27MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.6MB / 298kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "4.47%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.56%", "MemUsage": "1.817GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.8MB / 16.8MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "2.92%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.70%", "MemUsage": "666.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.95MB", "CPUPerc": "3.00%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.72MB / 12MB", "PIDs": "73"}, {"BlockIO": "217MB / 553kB", "CPUPerc": "1.07%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "898kB / 515kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.27%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "130kB / 104kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.37%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.60%", "MemUsage": "325.6MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 615kB", "PIDs": "62"}, {"BlockIO": "0B / 504kB", "CPUPerc": "0.10%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "44.7kB / 51kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "3.45%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.62MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "363kB / 408kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:17.342407+00:00", "phase": "idle", "cpu": 13.0, "max_memory_percent": 60.56, "docker_memory_percent": 50.34, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.34%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.6MB / 328kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.25%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "140kB / 114kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.23%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.27MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.61MB / 300kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "5.70%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.56%", "MemUsage": "1.817GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.9MB / 16.9MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "0.98%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.70%", "MemUsage": "666.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 8.99MB", "CPUPerc": "2.40%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.75MB / 12MB", "PIDs": "73"}, {"BlockIO": "217MB / 553kB", "CPUPerc": "2.01%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "904kB / 522kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.28%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "133kB / 106kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.51%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.60%", "MemUsage": "325.6MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 616kB", "PIDs": "62"}, {"BlockIO": "0B / 504kB", "CPUPerc": "0.30%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "45kB / 51.2kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.49MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "364kB / 409kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:24.064915+00:00", "phase": "idle", "cpu": 40.0, "max_memory_percent": 60.56, "docker_memory_percent": 50.4, "docker_backend_cpu": 4.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.12%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.6MB / 330kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.11%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "142kB / 116kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.13%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.27MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.61MB / 303kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "2.73%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.56%", "MemUsage": "1.817GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "89.9MB / 16.9MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "0.54%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.72%", "MemUsage": "667.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90MB / 87.3MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.05MB", "CPUPerc": "1.20%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.79MB / 12.1MB", "PIDs": "73"}, {"BlockIO": "217MB / 553kB", "CPUPerc": "1.34%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "911kB / 528kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.11%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "134kB / 107kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "33.65%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.73%", "MemUsage": "329.7MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 616kB", "PIDs": "62"}, {"BlockIO": "0B / 516kB", "CPUPerc": "0.06%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "45.1kB / 51.3kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "366kB / 411kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:31.216732+00:00", "phase": "idle", "cpu": 91.38, "max_memory_percent": 60.51, "docker_memory_percent": 51.45, "docker_backend_cpu": 16.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.30%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.61MB / 332kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "145kB / 118kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.59%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.61MB / 305kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 130MB", "CPUPerc": "3.96%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.51%", "MemUsage": "1.815GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90MB / 17.2MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.81%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.73%", "MemUsage": "667.5MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.3MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.09MB", "CPUPerc": "77.03%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.36%", "MemUsage": "504.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.83MB / 12.1MB", "PIDs": "93"}, {"BlockIO": "217MB / 553kB", "CPUPerc": "1.20%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "918kB / 534kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.70%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "137kB / 109kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.38%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "10.77%", "MemUsage": "330.8MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 616kB", "PIDs": "62"}, {"BlockIO": "0B / 516kB", "CPUPerc": "0.19%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "45.3kB / 51.4kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "368kB / 414kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:38.324469+00:00", "phase": "idle", "cpu": 25.01, "max_memory_percent": 60.21, "docker_memory_percent": 50.73, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.31%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.61MB / 334kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.26%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.36MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "147kB / 120kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.26%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.61MB / 308kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "4.85%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.21%", "MemUsage": "1.806GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90MB / 17.3MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.33%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.73%", "MemUsage": "667.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.4MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.16MB", "CPUPerc": "7.81%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.86MB / 12.2MB", "PIDs": "73"}, {"BlockIO": "217MB / 553kB", "CPUPerc": "0.88%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "925kB / 541kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.22%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "139kB / 110kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "9.00%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.93%", "MemUsage": "366.5MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 616kB", "PIDs": "64"}, {"BlockIO": "0B / 516kB", "CPUPerc": "0.09%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "45.4kB / 51.4kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "369kB / 415kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:45.089829+00:00", "phase": "idle", "cpu": 18.6, "max_memory_percent": 60.21, "docker_memory_percent": 50.4, "docker_backend_cpu": 0.4, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.40%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.61MB / 336kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.34%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "149kB / 122kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.22%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.62MB / 310kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "5.34%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.21%", "MemUsage": "1.806GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90MB / 17.4MB", "PIDs": "432"}, {"BlockIO": "7.85MB / 198MB", "CPUPerc": "1.08%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.73%", "MemUsage": "667.6MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.4MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.22MB", "CPUPerc": "3.01%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.9MB / 12.2MB", "PIDs": "73"}, {"BlockIO": "217MB / 569kB", "CPUPerc": "1.70%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "931kB / 546kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.66%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.63MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "141kB / 113kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.51%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.8MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 616kB", "PIDs": "62"}, {"BlockIO": "0B / 516kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "45.6kB / 51.5kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.22%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "372kB / 418kB", "PIDs": "11"}]}
```

### 2027-01-02T10:15:45.225715+00:00

```sh
docker cp /tmp/pms-flink-health.py pms-engine-application-flink-jobmanager-1:/tmp/pms-flink-health.py
```

```text

exit_code=0
```

### 2027-01-02T10:15:45.287984+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 python3 /tmp/pms-flink-health.py
```

```text
{"job_id": "6fc5a384bcde3ecc42e6f4b48006767f", "name": "market-pulse-job", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 9, "in_progress": 0, "completed": 8, "failed": 1}, "last_checkpoint": {"id": 425, "status": "COMPLETED", "trigger_timestamp": 1798884934431, "end_to_end_duration": 25, "external_path": "file:/checkpoints/market-pulse/6fc5a384bcde3ecc42e6f4b48006767f/chk-425"}, "restored": {"id": 417, "restore_timestamp": 1798884507398, "is_savepoint": true, "external_path": "file:/checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b"}}
{"job_id": "c5d7bcd01944249a3a26e8ac3918d4ce", "name": "pms-price-engine", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 9, "in_progress": 0, "completed": 8, "failed": 1}, "last_checkpoint": {"id": 407, "status": "COMPLETED", "trigger_timestamp": 1798884928823, "end_to_end_duration": 33, "external_path": "file:/checkpoints/price-engine-payment-replay/c5d7bcd01944249a3a26e8ac3918d4ce/chk-407"}, "restored": {"id": 399, "restore_timestamp": 1798884502799, "is_savepoint": true, "external_path": "file:/checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2"}}
exit_code=0
```

### 2027-01-02T10:15:45.421185+00:00

```sh
docker compose create --help
```

```text
Usage:  docker compose create [OPTIONS] [SERVICE...]

Creates containers for a service

Options:
      --build            Build images before starting containers
      --dry-run          Execute command in dry run mode
      --force-recreate   Recreate containers even if their configuration
                         and image haven't changed
      --no-build         Don't build an image, even if it's policy
      --no-recreate      If containers already exist, don't recreate
                         them. Incompatible with --force-recreate.
      --pull string      Pull image before running
                         ("always"|"missing"|"never"|"build") (default
                         "policy")
      --quiet-pull       Pull without printing progress information
      --remove-orphans   Remove containers for services not defined in
                         the Compose file
      --scale scale      Scale SERVICE to NUM instances. Overrides the
                         scale setting in the Compose file if present.
  -y, --yes              Assume "yes" as answer to all prompts and run
                         non-interactively
exit_code=0
```

```json
{"at": "2027-01-02T10:15:52.231290+00:00", "phase": "idle", "cpu": 11.51, "max_memory_percent": 60.21, "docker_memory_percent": 50.41, "docker_backend_cpu": 15.6, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.35%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.61MB / 338kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.29%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "151kB / 124kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.54%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.62MB / 312kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "5.27%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.21%", "MemUsage": "1.806GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.1MB / 17.4MB", "PIDs": "432"}, {"BlockIO": "8MB / 198MB", "CPUPerc": "0.98%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.77%", "MemUsage": "668.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.4MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.26MB", "CPUPerc": "2.28%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.93MB / 12.2MB", "PIDs": "73"}, {"BlockIO": "217MB / 569kB", "CPUPerc": "1.03%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "410.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "940kB / 554kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.25%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "143kB / 114kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.40%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.8MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 617kB", "PIDs": "62"}, {"BlockIO": "0B / 516kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "45.7kB / 51.6kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "374kB / 420kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:15:59.403361+00:00", "phase": "idle", "cpu": 33.35, "max_memory_percent": 60.21, "docker_memory_percent": 50.77, "docker_backend_cpu": 3.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.20%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.61MB / 340kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.25%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "153kB / 125kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.22%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.62MB / 315kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "3.77%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.21%", "MemUsage": "1.806GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.1MB / 17.5MB", "PIDs": "432"}, {"BlockIO": "8MB / 198MB", "CPUPerc": "0.79%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.77%", "MemUsage": "668.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.4MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.31MB", "CPUPerc": "1.68%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "6.97MB / 12.3MB", "PIDs": "73"}, {"BlockIO": "217MB / 569kB", "CPUPerc": "0.81%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "410.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "947kB / 561kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.18%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "144kB / 115kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "25.27%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.98%", "MemUsage": "368.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 617kB", "PIDs": "64"}, {"BlockIO": "0B / 528kB", "CPUPerc": "0.15%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "46kB / 51.8kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.03%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "375kB / 422kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:16:06.578854+00:00", "phase": "idle", "cpu": 77.69, "max_memory_percent": 60.17, "docker_memory_percent": 51.37, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.25%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.62MB / 342kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "156kB / 127kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.36%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.29MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.62MB / 317kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "3.67%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.17%", "MemUsage": "1.805GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.1MB / 17.5MB", "PIDs": "432"}, {"BlockIO": "8MB / 198MB", "CPUPerc": "0.68%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.78%", "MemUsage": "669MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.5MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.36MB", "CPUPerc": "68.31%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.27%", "MemUsage": "497.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7MB / 12.3MB", "PIDs": "93"}, {"BlockIO": "217MB / 569kB", "CPUPerc": "3.66%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "410.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "952kB / 566kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.15%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "147kB / 117kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.2MB", "CPUPerc": "0.32%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 617kB", "PIDs": "62"}, {"BlockIO": "0B / 528kB", "CPUPerc": "0.07%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "46.2kB / 51.9kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "378kB / 425kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:16:13.052691+00:00", "phase": "idle", "cpu": 17.75, "max_memory_percent": 60.17, "docker_memory_percent": 50.4, "docker_backend_cpu": 1.9, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.15%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.62MB / 344kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.21%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "157kB / 129kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.27%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.63MB / 319kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "5.38%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.17%", "MemUsage": "1.805GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.2MB / 17.6MB", "PIDs": "432"}, {"BlockIO": "8MB / 198MB", "CPUPerc": "1.74%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.78%", "MemUsage": "669MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.5MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.45MB", "CPUPerc": "8.21%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.03MB / 12.3MB", "PIDs": "73"}, {"BlockIO": "217MB / 586kB", "CPUPerc": "0.95%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "410.7MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "960kB / 573kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.24%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "148kB / 118kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "0.48%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 617kB", "PIDs": "62"}, {"BlockIO": "0B / 528kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.66MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "46.3kB / 52kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "379kB / 426kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:16:20.211050+00:00", "phase": "idle", "cpu": 15.32, "max_memory_percent": 60.18, "docker_memory_percent": 50.41, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.33%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.62MB / 346kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.35%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "160kB / 131kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.24%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.63MB / 322kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "5.54%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.18%", "MemUsage": "1.805GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.2MB / 17.6MB", "PIDs": "432"}, {"BlockIO": "8MB / 198MB", "CPUPerc": "3.38%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.78%", "MemUsage": "669MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.5MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.51MB", "CPUPerc": "2.74%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.8MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.07MB / 12.4MB", "PIDs": "73"}, {"BlockIO": "217MB / 586kB", "CPUPerc": "1.64%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "966kB / 579kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.36%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "150kB / 119kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "0.48%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 617kB", "PIDs": "62"}, {"BlockIO": "0B / 528kB", "CPUPerc": "0.24%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.7MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "46.4kB / 52kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.02%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "381kB / 428kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:16:27.376932+00:00", "phase": "idle", "cpu": 14.62, "max_memory_percent": 60.17, "docker_memory_percent": 50.41, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.32%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.62MB / 348kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.37%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "162kB / 133kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.27%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.63MB / 325kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "5.49%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.17%", "MemUsage": "1.805GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.2MB / 17.7MB", "PIDs": "432"}, {"BlockIO": "8MB / 198MB", "CPUPerc": "0.98%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.78%", "MemUsage": "669MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.5MB / 87.4MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.54MB", "CPUPerc": "2.07%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "420.9MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.1MB / 12.4MB", "PIDs": "73"}, {"BlockIO": "217MB / 586kB", "CPUPerc": "1.22%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "974kB / 586kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.29%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "152kB / 121kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "0.44%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 618kB", "PIDs": "62"}, {"BlockIO": "0B / 541kB", "CPUPerc": "0.14%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.7MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "46.6kB / 52.1kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "3.03%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.53MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "383kB / 431kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:16:34.049206+00:00", "phase": "idle", "cpu": 15.51, "max_memory_percent": 60.31, "docker_memory_percent": 50.87, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.23%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.63MB / 350kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.24%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "164kB / 134kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.25%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.63MB / 327kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "4.53%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.31%", "MemUsage": "1.809GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.3MB / 18MB", "PIDs": "432"}, {"BlockIO": "8MB / 199MB", "CPUPerc": "1.39%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.79%", "MemUsage": "669.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.8MB / 87.5MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.58MB", "CPUPerc": "1.67%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.30%", "MemUsage": "421MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.14MB / 12.5MB", "PIDs": "73"}, {"BlockIO": "217MB / 586kB", "CPUPerc": "1.16%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "980kB / 592kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.30%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "154kB / 123kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "5.62%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "12.12%", "MemUsage": "372.4MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 618kB", "PIDs": "64"}, {"BlockIO": "0B / 541kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.7MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "46.7kB / 52.2kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "385kB / 433kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:16:41.189365+00:00", "phase": "idle", "cpu": 86.59, "max_memory_percent": 60.32, "docker_memory_percent": 51.44, "docker_backend_cpu": 24.900000000000002, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.28%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.63MB / 352kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "166kB / 136kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.44%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.63MB / 329kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "4.49%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.32%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.3MB / 18.1MB", "PIDs": "432"}, {"BlockIO": "8MB / 199MB", "CPUPerc": "1.83%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.79%", "MemUsage": "669.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.9MB / 87.5MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.63MB", "CPUPerc": "69.29%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.27%", "MemUsage": "497.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.18MB / 12.5MB", "PIDs": "98"}, {"BlockIO": "217MB / 602kB", "CPUPerc": "4.72%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "987kB / 598kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "4.49%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "156kB / 125kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "0.34%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 618kB", "PIDs": "62"}, {"BlockIO": "0B / 541kB", "CPUPerc": "0.29%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.73MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "47kB / 52.4kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.20%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "388kB / 436kB", "PIDs": "11"}]}
```

### 2027-01-02T10:16:43.278881+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 python3 -c 'import json,urllib.request; g=lambda p: json.load(urllib.request.urlopen("http://localhost:8081"+p,timeout=10)); [(print(json.dumps({"job":j["name"],"latest_failed_checkpoint":g("/jobs/"+j["jid"]+"/checkpoints")["latest"].get("failed")}))) for j in g("/jobs/overview")["jobs"]]'
```

```text
{"job": "market-pulse-job", "latest_failed_checkpoint": null}
{"job": "pms-price-engine", "latest_failed_checkpoint": null}
exit_code=0
```

```json
{"at": "2027-01-02T10:16:48.365658+00:00", "phase": "idle", "cpu": 16.25, "max_memory_percent": 60.32, "docker_memory_percent": 50.48, "docker_backend_cpu": 5.8999999999999995, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.34%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.64MB / 358kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.23%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "168kB / 138kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.29%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.64MB / 332kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "5.43%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.32%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.4MB / 18.1MB", "PIDs": "432"}, {"BlockIO": "8MB / 199MB", "CPUPerc": "1.40%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.79%", "MemUsage": "669.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "90.9MB / 87.5MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.72MB", "CPUPerc": "3.05%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.31%", "MemUsage": "421MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.21MB / 12.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 602kB", "CPUPerc": "1.19%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "999kB / 607kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.26%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "158kB / 126kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "0.59%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 618kB", "PIDs": "62"}, {"BlockIO": "0B / 541kB", "CPUPerc": "0.18%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.74MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "47.2kB / 52.5kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "3.29%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.49MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "389kB / 437kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:16:55.107069+00:00", "phase": "idle", "cpu": 20.58, "max_memory_percent": 60.32, "docker_memory_percent": 50.48, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.25%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.75MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.64MB / 360kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.32%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "170kB / 140kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.26%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.64MB / 334kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "4.74%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.32%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.4MB / 18.2MB", "PIDs": "432"}, {"BlockIO": "8MB / 199MB", "CPUPerc": "0.91%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.79%", "MemUsage": "669.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91MB / 87.5MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.76MB", "CPUPerc": "3.32%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.31%", "MemUsage": "421.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.25MB / 12.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 602kB", "CPUPerc": "6.86%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.19%", "MemUsage": "411.5MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.01MB / 615kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.29%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "159kB / 127kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "0.50%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 618kB", "PIDs": "62"}, {"BlockIO": "0B / 541kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.74MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "47.3kB / 52.6kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "3.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "391kB / 439kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:17:02.263453+00:00", "phase": "idle", "cpu": 12.18, "max_memory_percent": 60.32, "docker_memory_percent": 50.49, "docker_backend_cpu": 40.5, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.50%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.33%", "MemUsage": "64MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.65MB / 362kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.25%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "172kB / 142kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.29%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.64MB / 337kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "5.17%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.32%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.4MB / 18.2MB", "PIDs": "432"}, {"BlockIO": "8MB / 199MB", "CPUPerc": "1.05%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.79%", "MemUsage": "669.5MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91MB / 87.5MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.8MB", "CPUPerc": "2.43%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.31%", "MemUsage": "421MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.28MB / 12.6MB", "PIDs": "73"}, {"BlockIO": "217MB / 602kB", "CPUPerc": "1.20%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.02MB / 621kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.25%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "162kB / 129kB", "PIDs": "2"}, {"BlockIO": "778kB / 83.3MB", "CPUPerc": "0.35%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.06%", "MemUsage": "339.9MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 619kB", "PIDs": "62"}, {"BlockIO": "0B / 553kB", "CPUPerc": "0.19%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.74MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "47.5kB / 52.6kB", "PIDs": "64"}, {"BlockIO": "11.6MB / 6.15MB", "CPUPerc": "0.50%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.48%", "MemUsage": "38.48MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "393kB / 442kB", "PIDs": "11"}]}
```

### 2027-01-02T10:17:03.053164+00:00

```sh
python3 /tmp/pms-summarize-idle.py
```

```text
{
  "window_start": "2027-01-02 10:11:21.272334+00:00",
  "window_end": "2027-01-02 10:17:03.028717+00:00",
  "elapsed_seconds": 341.8,
  "samples": 49,
  "containers": {
    "pms-engine-application-api-1": {
      "samples": 49,
      "cpu_min": 0.11,
      "cpu_mean": 0.94,
      "cpu_max": 5.7,
      "memory_percent_max": 0.56,
      "last_memory_usage": "44.54MiB / 7.75GiB"
    },
    "pms-engine-application-flink-jobmanager-1": {
      "samples": 49,
      "cpu_min": 0.54,
      "cpu_mean": 1.72,
      "cpu_max": 11.21,
      "memory_percent_max": 22.07,
      "last_memory_usage": "669.5MiB / 3GiB"
    },
    "pms-engine-application-flink-taskmanager-1": {
      "samples": 49,
      "cpu_min": 2.71,
      "cpu_mean": 5.41,
      "cpu_max": 16.65,
      "memory_percent_max": 60.79,
      "last_memory_usage": "1.81GiB / 3GiB"
    },
    "pms-engine-application-kafka-1": {
      "samples": 49,
      "cpu_min": 1.15,
      "cpu_mean": 16.92,
      "cpu_max": 77.03,
      "memory_percent_max": 6.36,
      "last_memory_usage": "421MiB / 7.75GiB"
    },
    "pms-engine-application-kafka-connect-1": {
      "samples": 49,
      "cpu_min": 0.63,
      "cpu_mean": 1.6,
      "cpu_max": 6.86,
      "memory_percent_max": 5.19,
      "last_memory_usage": "411.3MiB / 7.75GiB"
    },
    "pms-engine-application-lakehouse-consumer-1": {
      "samples": 49,
      "cpu_min": 0.08,
      "cpu_mean": 0.28,
      "cpu_max": 0.5,
      "memory_percent_max": 8.33,
      "last_memory_usage": "64MiB / 768MiB"
    },
    "pms-engine-application-localstack-1": {
      "samples": 49,
      "cpu_min": 0.22,
      "cpu_mean": 4.69,
      "cpu_max": 33.65,
      "memory_percent_max": 12.12,
      "last_memory_usage": "339.9MiB / 3GiB"
    },
    "pms-engine-application-payment-replay-mirror-1": {
      "samples": 49,
      "cpu_min": 0.1,
      "cpu_mean": 0.27,
      "cpu_max": 0.54,
      "memory_percent_max": 0.36,
      "last_memory_usage": "28.35MiB / 7.75GiB"
    },
    "pms-engine-application-postgres-1": {
      "samples": 49,
      "cpu_min": 0.0,
      "cpu_mean": 1.03,
      "cpu_max": 3.5,
      "memory_percent_max": 0.49,
      "last_memory_usage": "38.48MiB / 7.75GiB"
    },
    "pms-engine-application-price-history-projector-1": {
      "samples": 49,
      "cpu_min": 0.09,
      "cpu_mean": 1.16,
      "cpu_max": 10.0,
      "memory_percent_max": 14.56,
      "last_memory_usage": "37.28MiB / 256MiB"
    },
    "pms-engine-application-zookeeper-1": {
      "samples": 49,
      "cpu_min": 0.05,
      "cpu_mean": 0.14,
      "cpu_max": 0.33,
      "memory_percent_max": 1.24,
      "last_memory_usage": "98.74MiB / 7.75GiB"
    }
  },
  "sample_span_seconds": 335.7,
  "total_cpu": {
    "min": 11.51,
    "mean": 34.15,
    "max": 91.38
  },
  "max_running_container_memory_over_vm_percent": 51.45
}
exit_code=0
```

### 2027-01-02T10:17:03.101233+00:00

```sh
docker exec pms-engine-application-payment-replay-mirror-1 /app/.venv/bin/python /tmp/pms-kafka-idle-lag.py
```

```text
{"group": "pms-payment-replay-mirror-v4", "total_committed_lag": 0, "partitions": [{"topic": "payment-events.v1", "partition": 0, "committed": 185, "end": 185, "lag": 0}]}
{"group": "pms-ui-price-history-v1", "total_committed_lag": 0, "partitions": [{"topic": "price-decision-events.v1", "partition": 0, "committed": 251769, "end": 251769, "lag": 0}]}
{"group": "pms-price-rebuild-live-v4", "total_committed_lag": 0, "partitions": [{"topic": "pricing-strategies.v1", "partition": 0, "committed": 72, "end": 72, "lag": 0}, {"topic": "apartment-market-segments.v1", "partition": 0, "committed": 74, "end": 74, "lag": 0}, {"topic": "cost-allocation-rules.v1", "partition": 0, "committed": 4, "end": 4, "lag": 0}, {"topic": "manual-overrides.v1", "partition": 0, "committed": 10, "end": 10, "lag": 0}, {"topic": "cost-definitions.v1", "partition": 0, "committed": 4, "end": 4, "lag": 0}, {"topic": "market-price-bridge.v1", "partition": 0, "committed": 468840, "end": 468840, "lag": 0}, {"topic": "price-engine-payment-replay-live.v4", "partition": 0, "committed": 65, "end": 65, "lag": 0}, {"topic": "owner-contracts.v1", "partition": 0, "committed": 60, "end": 60, "lag": 0}, {"topic": "booking-events.v1", "partition": 0, "committed": 965, "end": 965, "lag": 0}]}
{"group": "pms-market-rebuild-1", "total_committed_lag": 0, "partitions": [{"topic": "booking-events.v1", "partition": 0, "committed": 965, "end": 965, "lag": 0}, {"topic": "market-price-bridge.v1", "partition": 0, "committed": 468840, "end": 468840, "lag": 0}]}
price_history_topic_end {TopicPartition(topic='price-decision-events.v1', partition=0): 251769}
exit_code=0
```

### 2027-01-02T10:17:03.535865+00:00

```sh
docker cp tests/live_history_acceptance.py pms-engine-application-lakehouse-consumer-1:/tmp/live_history_acceptance.py
```

```text

exit_code=0
```

### 2027-01-02T10:17:03.592050+00:00

```sh
docker exec pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python /tmp/live_history_acceptance.py
```

```text
{"status": "PASS", "kafka_end": 251769, "bronze_next_offset": 251769, "decision_id": "3210ec2c-c18b-472f-8904-8361632380fc", "ui_projection_rows": 1, "dynamodb_matches": true, "s3_object": "warehouse/bronze/price-decisions/ingest_date=2027-01-02/resource_name=price-decision-events.v1/kafka_partition=0/offset_start=251738_offset_end_exclusive=251769.jsonl.gz"}
exit_code=0
```

```json
{"at": "2027-01-02T10:17:09.426281+00:00", "phase": "validation", "cpu": 44.64, "max_memory_percent": 60.33, "docker_memory_percent": 50.93, "docker_backend_cpu": 0.7, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.20%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.75MB / 374kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.30%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "184kB / 149kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.21%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.64MB / 339kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 131MB", "CPUPerc": "4.40%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.33%", "MemUsage": "1.81GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.5MB / 18.2MB", "PIDs": "432"}, {"BlockIO": "8MB / 199MB", "CPUPerc": "0.74%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "21.53%", "MemUsage": "661.5MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91MB / 87.5MB", "PIDs": "102"}, {"BlockIO": "492kB / 9.83MB", "CPUPerc": "3.29%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.31%", "MemUsage": "421.1MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.33MB / 12.7MB", "PIDs": "73"}, {"BlockIO": "217MB / 602kB", "CPUPerc": "1.24%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.02MB / 627kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.29%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "163kB / 130kB", "PIDs": "2"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "32.22%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "12.49%", "MemUsage": "383.6MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 627kB", "PIDs": "64"}, {"BlockIO": "0B / 553kB", "CPUPerc": "0.11%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.74MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "47.6kB / 52.7kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "1.64%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "396kB / 445kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:17:16.557690+00:00", "phase": "validation", "cpu": 295.43, "max_memory_percent": 60.43, "docker_memory_percent": 53.18, "docker_backend_cpu": 2.6, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.25%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.75MB / 376kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.20%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "187kB / 151kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "1.16%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.65MB / 342kB", "PIDs": "2"}, {"BlockIO": "31.4MB / 134MB", "CPUPerc": "24.43%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "60.43%", "MemUsage": "1.813GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.5MB / 18.5MB", "PIDs": "425"}, {"BlockIO": "8.26MB / 199MB", "CPUPerc": "187.18%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "26.15%", "MemUsage": "803.3MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91.2MB / 87.6MB", "PIDs": "139"}, {"BlockIO": "492kB / 9.89MB", "CPUPerc": "76.26%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.27%", "MemUsage": "497.6MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.36MB / 12.7MB", "PIDs": "93"}, {"BlockIO": "217MB / 618kB", "CPUPerc": "0.61%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.03MB / 634kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "4.59%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "166kB / 133kB", "PIDs": "2"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.39%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.07%", "MemUsage": "340.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 627kB", "PIDs": "62"}, {"BlockIO": "0B / 553kB", "CPUPerc": "0.05%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.74MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "47.8kB / 52.8kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "0.31%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "399kB / 448kB", "PIDs": "11"}]}
```

### 2027-01-02T10:17:15.623135+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/idle-cpu-20270102-price c5d7bcd01944249a3a26e8ac3918d4ce -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "c5d7bcd01944249a3a26e8ac3918d4ce" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job c5d7bcd01944249a3a26e8ac3918d4ce.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/idle-cpu-20270102-price/savepoint-c5d7bc-7a98b9c00dc7
exit_code=0
```

```json
{"at": "2027-01-02T10:17:23.062091+00:00", "phase": "validation", "cpu": 12.03, "max_memory_percent": 45.24, "docker_memory_percent": 44.98, "docker_backend_cpu": 16.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.36%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.76MB / 378kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.32%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "189kB / 153kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.43%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.65MB / 344kB", "PIDs": "2"}, {"BlockIO": "32.1MB / 134MB", "CPUPerc": "2.67%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "45.24%", "MemUsage": "1.357GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.6MB / 18.6MB", "PIDs": "173"}, {"BlockIO": "8.32MB / 199MB", "CPUPerc": "0.97%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.67%", "MemUsage": "696.4MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91.3MB / 87.6MB", "PIDs": "73"}, {"BlockIO": "492kB / 9.96MB", "CPUPerc": "5.02%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.31%", "MemUsage": "421.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.38MB / 12.7MB", "PIDs": "73"}, {"BlockIO": "217MB / 618kB", "CPUPerc": "1.14%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.04MB / 640kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.25%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "168kB / 134kB", "PIDs": "2"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.48%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.07%", "MemUsage": "340.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 627kB", "PIDs": "62"}, {"BlockIO": "0B / 553kB", "CPUPerc": "0.39%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "48.1kB / 53kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "400kB / 450kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:17:30.233630+00:00", "phase": "validation", "cpu": 20.67, "max_memory_percent": 45.24, "docker_memory_percent": 45.42, "docker_backend_cpu": 3.6, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.22%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.76MB / 380kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "191kB / 155kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.16%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.65MB / 346kB", "PIDs": "2"}, {"BlockIO": "32.1MB / 134MB", "CPUPerc": "2.44%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "45.24%", "MemUsage": "1.357GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.6MB / 18.6MB", "PIDs": "173"}, {"BlockIO": "8.32MB / 199MB", "CPUPerc": "2.04%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.68%", "MemUsage": "696.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91.3MB / 87.6MB", "PIDs": "73"}, {"BlockIO": "492kB / 10MB", "CPUPerc": "3.94%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.38%", "MemUsage": "427MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.4MB / 12.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 618kB", "CPUPerc": "0.80%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.04MB / 647kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.21%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "169kB / 135kB", "PIDs": "2"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "10.51%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "12.00%", "MemUsage": "368.5MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 627kB", "PIDs": "64"}, {"BlockIO": "0B / 565kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "48.2kB / 53.1kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "402kB / 451kB", "PIDs": "11"}]}
```

### 2027-01-02T10:17:30.985009+00:00

```sh
python3 -c 'import subprocess,re; r=subprocess.run(["docker","logs","--since","2027-01-02T10:08:00Z","pms-engine-application-flink-jobmanager-1"],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True); print("\n".join(x for x in r.stdout.splitlines() if re.search("[Cc]heckpoint.*(fail|declin)|[Ff]ailed.*[Cc]heckpoint|[Dd]eclin.*[Cc]heckpoint",x))[:7000])'
```

```text
2027-01-02 10:08:27,529 INFO  org.apache.flink.runtime.checkpoint.CheckpointFailureManager [] - Failed to trigger checkpoint for job c5d7bcd01944249a3a26e8ac3918d4ce since Checkpoint triggering task Source: payment-events -> Map, _stream_key_by_map_operator (1/1) of job c5d7bcd01944249a3a26e8ac3918d4ce is not being executed at the moment. Aborting checkpoint. Failure reason: Not all required tasks are currently running..
2027-01-02 10:08:34,129 INFO  org.apache.flink.runtime.checkpoint.CheckpointFailureManager [] - Failed to trigger checkpoint for job 6fc5a384bcde3ecc42e6f4b48006767f since Checkpoint triggering task Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator (1/1) of job 6fc5a384bcde3ecc42e6f4b48006767f is not being executed at the moment. Aborting checkpoint. Failure reason: Not all required tasks are currently running..
exit_code=0
```

```json
{"at": "2027-01-02T10:17:37.362004+00:00", "phase": "validation", "cpu": 32.19, "max_memory_percent": 45.2, "docker_memory_percent": 45.67, "docker_backend_cpu": 2.5, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.31%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.76MB / 382kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.17%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "193kB / 156kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.25%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.66%", "MemUsage": "37.53MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.65MB / 349kB", "PIDs": "2"}, {"BlockIO": "32.1MB / 134MB", "CPUPerc": "3.03%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "45.20%", "MemUsage": "1.356GiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.6MB / 18.7MB", "PIDs": "173"}, {"BlockIO": "8.32MB / 199MB", "CPUPerc": "19.85%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "24.28%", "MemUsage": "745.9MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91.4MB / 87.6MB", "PIDs": "98"}, {"BlockIO": "492kB / 10MB", "CPUPerc": "1.64%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.38%", "MemUsage": "427MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.42MB / 12.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 618kB", "CPUPerc": "0.91%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.05MB / 653kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "5.57%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "172kB / 137kB", "PIDs": "2"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.33%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.07%", "MemUsage": "340.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 627kB", "PIDs": "62"}, {"BlockIO": "0B / 565kB", "CPUPerc": "0.12%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "48.4kB / 53.2kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "0.01%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.5MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "403kB / 453kB", "PIDs": "11"}]}
```

### 2027-01-02T10:17:37.161379+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/idle-cpu-20270102-market 6fc5a384bcde3ecc42e6f4b48006767f -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "6fc5a384bcde3ecc42e6f4b48006767f" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job 6fc5a384bcde3ecc42e6f4b48006767f.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/idle-cpu-20270102-market/savepoint-6fc5a3-c407fcb36ed9
exit_code=0
```

```json
{"at": "2027-01-02T10:17:44.098812+00:00", "phase": "validation", "cpu": 13.87, "max_memory_percent": 32.58, "docker_memory_percent": 40.11, "docker_backend_cpu": 0.3, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.22%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.76MB / 384kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.21%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "195kB / 158kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "6.57%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.57%", "MemUsage": "37.29MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.66MB / 351kB", "PIDs": "2"}, {"BlockIO": "32.6MB / 134MB", "CPUPerc": "0.97%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "32.58%", "MemUsage": "1001MiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.6MB / 18.8MB", "PIDs": "63"}, {"BlockIO": "8.32MB / 199MB", "CPUPerc": "1.01%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.55%", "MemUsage": "692.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91.5MB / 87.7MB", "PIDs": "65"}, {"BlockIO": "492kB / 10.1MB", "CPUPerc": "1.53%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.38%", "MemUsage": "427MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.43MB / 12.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 635kB", "CPUPerc": "1.12%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.06MB / 659kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.22%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.53MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "173kB / 138kB", "PIDs": "2"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.42%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.07%", "MemUsage": "340.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 627kB", "PIDs": "62"}, {"BlockIO": "0B / 565kB", "CPUPerc": "0.09%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "48.5kB / 53.2kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "1.51%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.51MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "406kB / 456kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:17:51.236727+00:00", "phase": "validation", "cpu": 79.26, "max_memory_percent": 32.56, "docker_memory_percent": 41.14, "docker_backend_cpu": 16.5, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.26%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.77MB / 386kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.22%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "197kB / 160kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.24%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.66MB / 354kB", "PIDs": "2"}, {"BlockIO": "32.6MB / 134MB", "CPUPerc": "1.86%", "Container": "21015be80ec37f5aa840f31634c14c56abb3b100754812625c347a5849c467d2", "ID": "21015be80ec3", "MemPerc": "32.56%", "MemUsage": "1000MiB / 3GiB", "Name": "pms-engine-application-flink-taskmanager-1", "NetIO": "90.6MB / 18.8MB", "PIDs": "63"}, {"BlockIO": "8.32MB / 199MB", "CPUPerc": "1.29%", "Container": "bc49687335d0e9fc12bed659ed387a5d668bd42189bcf40b0f0431f0088860bd", "ID": "bc49687335d0", "MemPerc": "22.55%", "MemUsage": "692.7MiB / 3GiB", "Name": "pms-engine-application-flink-jobmanager-1", "NetIO": "91.5MB / 87.7MB", "PIDs": "65"}, {"BlockIO": "492kB / 10.2MB", "CPUPerc": "73.79%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "6.42%", "MemUsage": "509.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.44MB / 12.8MB", "PIDs": "99"}, {"BlockIO": "217MB / 635kB", "CPUPerc": "0.92%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.18%", "MemUsage": "411.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.07MB / 668kB", "PIDs": "50"}, {"BlockIO": "0B / 0B", "CPUPerc": "0.26%", "Container": "ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e", "ID": "ab25da965574", "MemPerc": "0.56%", "MemUsage": "44.54MiB / 7.75GiB", "Name": "pms-engine-application-api-1", "NetIO": "174kB / 139kB", "PIDs": "2"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.30%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.07%", "MemUsage": "340.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 628kB", "PIDs": "62"}, {"BlockIO": "0B / 565kB", "CPUPerc": "0.10%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "48.6kB / 53.3kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "0.02%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.49%", "MemUsage": "38.75MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "407kB / 458kB", "PIDs": "11"}]}
```

```json
{"at": "2027-01-02T10:17:58.378309+00:00", "phase": "validation", "cpu": 14.14, "max_memory_percent": 14.56, "docker_memory_percent": 18.11, "docker_backend_cpu": 5.5, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.37%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.77MB / 388kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.34%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "199kB / 162kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.37%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.66MB / 356kB", "PIDs": "2"}, {"BlockIO": "492kB / 10.3MB", "CPUPerc": "3.72%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.38%", "MemUsage": "427.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.46MB / 12.8MB", "PIDs": "73"}, {"BlockIO": "217MB / 676kB", "CPUPerc": "8.11%", "Container": "24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e", "ID": "24e2dd0cb976", "MemPerc": "5.17%", "MemUsage": "410.3MiB / 7.75GiB", "Name": "pms-engine-application-kafka-connect-1", "NetIO": "1.08MB / 679kB", "PIDs": "18"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.48%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.08%", "MemUsage": "340.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 628kB", "PIDs": "62"}, {"BlockIO": "0B / 586kB", "CPUPerc": "0.14%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "48.8kB / 53.4kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "0.61%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.40%", "MemUsage": "31.44MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "409kB / 459kB", "PIDs": "8"}]}
```

```json
{"at": "2027-01-02T10:18:05.089989+00:00", "phase": "validation", "cpu": 7.76, "max_memory_percent": 14.57, "docker_memory_percent": 12.95, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.17%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.77MB / 390kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.16%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.35MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "202kB / 164kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "2.69%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.57%", "MemUsage": "37.29MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.66MB / 359kB", "PIDs": "2"}, {"BlockIO": "492kB / 10.3MB", "CPUPerc": "1.47%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.39%", "MemUsage": "427.4MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.47MB / 12.8MB", "PIDs": "73"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.41%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.08%", "MemUsage": "340.2MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 628kB", "PIDs": "62"}, {"BlockIO": "0B / 590kB", "CPUPerc": "0.25%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "49.1kB / 53.6kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "2.61%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.40%", "MemUsage": "31.58MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "410kB / 459kB", "PIDs": "8"}]}
```

```json
{"at": "2027-01-02T10:18:12.226762+00:00", "phase": "validation", "cpu": 2.27, "max_memory_percent": 14.56, "docker_memory_percent": 12.94, "docker_backend_cpu": 0.2, "samples_above_cpu_limit": 0, "containers": [{"BlockIO": "352kB / 2.88MB", "CPUPerc": "0.22%", "Container": "332846c24009183aeb7838f55d3bb495bce1357cc0493b547dd2321638bbf78a", "ID": "332846c24009", "MemPerc": "8.30%", "MemUsage": "63.76MiB / 768MiB", "Name": "pms-engine-application-lakehouse-consumer-1", "NetIO": "4.77MB / 392kB", "PIDs": "1"}, {"BlockIO": "180kB / 69.6kB", "CPUPerc": "0.26%", "Container": "20e045d1acd5c7c68461c25b1b223c88e74389595024053fe51fd89e8e10ada6", "ID": "20e045d1acd5", "MemPerc": "0.36%", "MemUsage": "28.36MiB / 7.75GiB", "Name": "pms-engine-application-payment-replay-mirror-1", "NetIO": "204kB / 166kB", "PIDs": "2"}, {"BlockIO": "602kB / 700kB", "CPUPerc": "0.25%", "Container": "4112ca509fdfc2c457cef5f3607aea6a424368e68c065363e0911b8d6ca592b9", "ID": "4112ca509fdf", "MemPerc": "14.56%", "MemUsage": "37.28MiB / 256MiB", "Name": "pms-engine-application-price-history-projector-1", "NetIO": "4.66MB / 361kB", "PIDs": "2"}, {"BlockIO": "492kB / 10.4MB", "CPUPerc": "1.12%", "Container": "8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20", "ID": "8a8a611cea80", "MemPerc": "5.38%", "MemUsage": "427.2MiB / 7.75GiB", "Name": "pms-engine-application-kafka-1", "NetIO": "7.47MB / 12.8MB", "PIDs": "73"}, {"BlockIO": "799kB / 83.3MB", "CPUPerc": "0.28%", "Container": "0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b", "ID": "0b586fa21db0", "MemPerc": "11.08%", "MemUsage": "340.3MiB / 3GiB", "Name": "pms-engine-application-localstack-1", "NetIO": "7MB / 628kB", "PIDs": "62"}, {"BlockIO": "0B / 590kB", "CPUPerc": "0.14%", "Container": "24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c", "ID": "24b43211f6bf", "MemPerc": "1.24%", "MemUsage": "98.8MiB / 7.75GiB", "Name": "pms-engine-application-zookeeper-1", "NetIO": "49.2kB / 53.7kB", "PIDs": "64"}, {"BlockIO": "11.7MB / 6.15MB", "CPUPerc": "0.00%", "Container": "f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999", "ID": "f24716798d5f", "MemPerc": "0.40%", "MemUsage": "31.44MiB / 7.75GiB", "Name": "pms-engine-application-postgres-1", "NetIO": "410kB / 460kB", "PIDs": "8"}]}
```

### 2027-01-02T10:17:56.326235+00:00

```sh
docker stop --timeout 20 pms-engine-application-payment-replay-mirror-1 pms-engine-application-price-history-projector-1 pms-engine-application-lakehouse-consumer-1 pms-engine-application-api-1 pms-engine-application-kafka-connect-1 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1
```

```text
pms-engine-application-payment-replay-mirror-1
pms-engine-application-price-history-projector-1
pms-engine-application-lakehouse-consumer-1
pms-engine-application-api-1
pms-engine-application-kafka-connect-1
pms-engine-application-flink-taskmanager-1
pms-engine-application-flink-jobmanager-1
exit_code=0
```

### 2027-01-02T10:18:16.630185+00:00

```sh
docker stop --timeout 60 pms-engine-application-kafka-1
```

```text
pms-engine-application-kafka-1
exit_code=0
```

### 2027-01-02T10:18:17.428737+00:00

```sh
docker stop --timeout 20 pms-engine-application-zookeeper-1 pms-engine-application-postgres-1 pms-engine-application-localstack-1
```

```text
pms-engine-application-zookeeper-1
pms-engine-application-postgres-1
pms-engine-application-localstack-1
exit_code=0
```

```json
{"at": "2027-01-02T10:18:19.354291+00:00", "phase": "validation", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.5, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:18:24.428350+00:00", "phase": "validation", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.5, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:18:29.510203+00:00", "phase": "validation", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:18:34.590069+00:00", "phase": "validation", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.0, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:18:39.675352+00:00", "phase": "validation", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.7, "samples_above_cpu_limit": 0, "containers": []}
```

```json
{"at": "2027-01-02T10:18:44.747273+00:00", "phase": "validation", "cpu": 0, "max_memory_percent": 0, "docker_memory_percent": 0.0, "docker_backend_cpu": 0.1, "samples_above_cpu_limit": 0, "containers": []}
```

### 2027-01-02T10:18:48.495704+00:00

```sh
scripts/demo-compose up --no-start --no-deps --no-build --force-recreate kafka kafka-connect flink-taskmanager flink-jobmanager
```

```text
time="2027-01-02T11:18:48+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-1 Recreate 
 Container pms-engine-application-kafka-1 Recreated 
 Container pms-engine-application-flink-jobmanager-1 Recreate 
 Container pms-engine-application-kafka-connect-1 Recreate 
 Container pms-engine-application-flink-jobmanager-1 Recreated 
 Container pms-engine-application-flink-taskmanager-1 Recreate 
 Container pms-engine-application-kafka-connect-1 Recreated 
 Container pms-engine-application-flink-taskmanager-1 Recreated
exit_code=0
```

### 2027-01-02T10:18:49.098038+00:00

```sh
docker inspect --format '{{.Name}} state={{.State.Status}} cpu_nanos={{.HostConfig.NanoCpus}} memory={{.HostConfig.Memory}}' pms-engine-application-kafka-1 pms-engine-application-kafka-connect-1 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1
```

```text
/pms-engine-application-kafka-1 state=created cpu_nanos=0 memory=0
/pms-engine-application-kafka-connect-1 state=created cpu_nanos=0 memory=0
/pms-engine-application-flink-taskmanager-1 state=created cpu_nanos=0 memory=3221225472
/pms-engine-application-flink-jobmanager-1 state=created cpu_nanos=0 memory=3221225472
exit_code=0
```

### 2027-01-02T10:18:49.153052+00:00

```sh
docker rm pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-lakehouse-consumer-1
exit_code=0
```

### 2027-01-02T10:18:49.215914+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```

Resource guard exited


## Controlled-run outcome

The three new images were built sequentially and their effective imports verified: Flink 0.3 and mirror/history 0.2 contain only kafka-python 2.2.15; projector 0.1 contains only 2.2.17. No kafka-python-ng namespace collision was found. Both jobs restored from the preceding orderly savepoints, with 17/17 and 7/7 tasks running. The first scheduled checkpoint in each job was declined while source tasks were still starting (exact messages above); subsequent checkpoints completed, including IDs 407/425 with 33/25 ms duration during the idle check. Do not describe the startup as having zero checkpoint failures.

### Measured comparison

The valid window ran 10:11:21.272334–10:17:03.028717 UTC: 341.8 seconds wall time, 335.7 seconds between first/last sample, 49 samples, all 11 service containers present. No market/reservation simulators ran. The four JVM containers had access to the full 10 CPUs of this Docker VM; mirror/projector had no CPU quotas. The initial one-core startup restriction was not active during this comparison.

| Service | Earlier idle incident (single Docker sample) | Corrected idle mean | Corrected idle max |
|---|---:|---:|---:|
| Flink TaskManager | 105.28% | 5.41% | 16.65% |
| Payment mirror | 102.78% | 0.27% | 0.54% |
| UI history projector | 125.96% | 1.16% | 10.00% |

Project aggregate CPU: mean 34.15%, min 11.51%, max 91.38%. TaskManager memory peaked at 60.79% of 3 GiB; last observed usage was 1.81 GiB. Maximum summed running-container memory was 51.45% of Docker VM capacity (not a direct host/VM RAM measurement). A host memory-pressure query reported 50% system-wide memory free. No 75% memory warning or 80% stop occurred during the second trial. The first trial's 582.82% startup spike did trigger the CPU stop as designed.

This supports a substantial reduction for the observed drained workload and duration; it is not a matched A/B benchmark, a continuous CPU trace, or production/long-soak capacity proof. Earlier figures are single incident samples, whereas corrected figures are means/maxima from the stated window. The delayed 120-second producer-expiry path was exercised: the real mirror forwarded one byte-identical existing event before the window, and the window continued for over five minutes without a new full-core loop. No costs, strategies or accounting rows were changed in PostgreSQL for that probe.

### End-to-end and shutdown

All four measured consumer groups ended with committed lag zero. Kafka history end, UI projection progress and Bronze PostgreSQL checkpoint agreed at 251769. The existing read-only acceptance probe found the last Kafka decision in PostgreSQL, the DynamoDB latest item, and the real S3 gzip JSONL object covering offsets [251738,251769). Cold storage therefore continued working after the dependency update; this checks the last record/path, not a rescan of the entire historical archive.

Both jobs were suspended with fresh canonical savepoints:

- Price: `file:/checkpoints/idle-cpu-20270102-price/savepoint-c5d7bc-7a98b9c00dc7`.
- Market: `file:/checkpoints/idle-cpu-20270102-market/savepoint-6fc5a3-c407fcb36ed9`.

All project services were stopped, Kafka before ZooKeeper. No volume/topic was deleted. Because `docker update --cpus 0` had not cleared NanoCpus, the four stopped JVM containers were recreated with normal Compose definitions and `--no-start --no-deps --no-build`; inspect confirmed state=created and NanoCpus=0. The stopped S3 container was removed to discard its temporary credentials; the image and durable data remain. Final docker ps output is empty. The resource guard was ended explicitly.

### Decision and remaining work

Accept the updated clients for this measured short idle profile, retaining the existing Flink memory allocation. Prefer sequential JVM startup with verified temporary startup CPU limits and a full-stack resource guard; overlapping TaskManager/Connect startup is not accepted. The non-starting cleanup is necessary if using temporary Docker runtime limits on this host.

A forced live coordinator disconnection/host sleep recovery was not exercised; that remains separate acceptance for the projector recovery path. Moderate sustained load and EC2 sizing/cost were not measured. Kafka still averaged 16.92% CPU in this idle window; its five-second Java-based health probe is a candidate for later investigation, not a confirmed root cause or a change made here. Memory warning/stop thresholds remain unchanged.

Pricing option 2 is accepted and documented in [ADR 0004](../adr/0004-strategy-triggered-recalculation.md). Its graph/state migration and implementation are still pending; no pricing-strategy trigger change was included in this Kafka-client comparison. The reference engine repository was not edited or pushed. No commit/push was requested or performed.

Publication artifacts: [raw idle samples](evidence/2027-01-02-idle-cpu/idle_samples.csv), [summary](evidence/2027-01-02-idle-cpu/idle_summary.json), and [recovery manifest](evidence/2027-01-02-idle-cpu/recovery_manifest.json). Raw commands/results, the initial failed startup and the invalid capped-window precondition are preserved above rather than discarded.

### 2027-01-02T10:20:15.219489+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T10:20:15.308854+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```

### 2027-01-02T10:20:54.236253+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T10:20:54.322684+00:00

```sh
docker ps --format '{{.Names}}'
```

```text

exit_code=0
```

### 2027-01-02T10:21:08.254787+00:00

```sh
git diff --check
```

```text

exit_code=0
```


## Later strategy implementation

The previously open strategy-trigger gap is implemented and tested in final image 0.5. See [the dedicated implementation bitácora](2027-01-02-strategy-trigger-implementation.md) for 64 operator tests, strategy/discount-only latency, unchanged financial data, savepoint restoration, the sleep-interrupted trial and final shutdown. The historical findings above are preserved.
