# gossipkv

A small distributed key-value store in C++17: **five or more data nodes
behind a load balancer**. A client can read and write through any node
(the load balancer picks one). The node answers at once, and the write then
**spreads gradually to the other nodes** (weak, eventual consistency). All
communication (client ↔ load balancer ↔ nodes, node ↔ node) is **RPC**
over TCP. No third-party libraries.

```
                           clients (kv, kvbench)
                                    │  RPC: get / put / delete
                           ┌────────▼────────┐
                           │  load balancer  │  round-robin over the nodes that are up,
                           │   kvlb  :8000   │  health check every 500 ms
                           └────────┬────────┘
          ┌────────────┬────────────┼────────────┬────────────┐
     ┌────▼───┐   ┌────▼───┐   ┌────▼───┐   ┌────▼───┐   ┌────▼───┐
     │ node 1 │   │ node 2 │   │ node 3 │   │ node 4 │   │ node 5 │   kvnode :8001..8005
     └────┬───┘   └────┬───┘   └────┬───┘   └────┬───┘   └────┬───┘   each holds ALL the data
          └────────────┴──── gossip + anti-entropy ───────────┘
                         (node ↔ node RPC, every 100 ms / 1 s)
```

| Requirement | How gossipkv meets it |
|---|---|
| At least five data nodes behind a load balancer | `scripts/cluster.sh start` runs 5 `kvnode` (any N works) and one `kvlb` in front |
| The client can read and write to any node, chosen by the LB | `kvlb` forwards every `get` / `put` / `delete` round-robin to a node that is up; any node accepts any request |
| Data is propagated gradually to the other nodes (weak consistency) | the node that took the write acknowledges it immediately; gossip and anti-entropy copy it to the others within about 100–300 ms; reads in between can be stale (measured in E2) |
| RPC-based communication | a small RPC layer (`src/rpc.*`): method name + string arguments → status + string results, framed over TCP |

How it relates to the reference
([Redis sharding](https://www.dragonflydb.io/guides/redis-sharding-how-it-works-pros-cons-best-practices)):
Redis Cluster partitions the keys into 16384 hash slots, and every key lives
on one primary and its replicas. gossipkv does the opposite on purpose:
every node keeps a **full replica** of the data, so any node can answer any
request without redirection. It borrows these ideas from Redis Cluster:
- **hashing keys into buckets:** FNV-1a into 64 buckets, used to compare
  data between nodes cheaply;
- **gossip** between nodes;
- **asynchronous replication**, which can serve stale reads.

The price is that capacity does not grow with more nodes, which sharding
gives (see [Limits](#9-limits)).

## Contents

1. [Build and test](#1-build-and-test)
2. [Quick start](#2-quick-start)
3. [Programs and scripts](#3-programs-and-scripts)
4. [How it works](#4-how-it-works)
5. [The RPC protocol](#5-the-rpc-protocol)
6. [Running on several machines](#6-running-on-several-machines)
7. [Tests](#7-tests)
8. [Experiments](#8-experiments)
9. [Limits](#9-limits)
10. [Source layout](#10-source-layout)

## 1. Build and test

Needs Linux, CMake ≥ 3.16 and a C++17 compiler. The figures need Python 3
with pandas and matplotlib.

```sh
cmake -B build && cmake --build build -j
./build/kv_tests              # 18 tests, about 7 s
./build/kv_tests lb_          # only the tests whose name starts with "lb_"
scripts/check.sh              # Release + ASan/UBSan + TSan builds, all tests, no warnings allowed
```

The build makes four programs: `kvnode` (data node), `kvlb` (load balancer),
`kv` (client) and `kvbench` (measurements).

## 2. Quick start

**Start 5 nodes and the load balancer:**

```sh
$ scripts/cluster.sh start
up: 5 nodes on ports 8001..8005, load balancer on 8000
```

**Write and read through the load balancer.** Each answer says which node
served it; consecutive requests go to different nodes:

```sh
$ build/kv put user:1 alice
OK (node n1)
$ build/kv get user:1          # read right after: n2 has not received it yet
(nil)   (node n2)
$ build/kv del user:1
OK (node n3)
```

That stale read is the weak consistency at work: `put` was answered by
n1, and the `get` right after it went to n2 before the update reached it.

**See the weak consistency.** `--node` bypasses the load balancer. Right
after a write only the node that took it has the value; a moment later all
of them do:

```sh
$ build/kv put color red; for i in 1 2 3 4 5; do build/kv --node 127.0.0.1:800$i get color; done
OK (node n4)
(nil)   (node n1)
(nil)   (node n2)
(nil)   (node n3)
red   (node n4)
(nil)   (node n5)
$ sleep 0.3; build/kv --node 127.0.0.1:8001 get color
red   (node n1)
```

**Check that the nodes agree.** `status` asks every node for its key count
and a digest of its data. Equal digests mean the same data:

```sh
$ scripts/cluster.sh status
node                  state  id        keys  digest
127.0.0.1:8001        up     n1           1  5185ba3d6222964e
127.0.0.1:8002        up     n2           1  5185ba3d6222964e
...
all reachable nodes have the same data
```

**Failures.** The load balancer stops sending requests to a dead node. A
node restarted empty copies the data back from its peers:

```sh
$ scripts/cluster.sh kill 3          # crash node 3
$ build/kvbench fill --keys 20000    # writes keep working: the LB skips node 3
fill: 20000 keys in 424 ms, 0 errors
$ scripts/cluster.sh restart 3       # node 3 comes back with no data ...
$ sleep 1.5; scripts/cluster.sh status
...
127.0.0.1:8003        up     n3       20001  4332e510de2cc431    # ... and has everything again
all reachable nodes have the same data
$ scripts/cluster.sh pause 2         # freeze node 2 (SIGSTOP), like a hung machine
$ scripts/cluster.sh resume 2
$ scripts/cluster.sh stop
```

## 3. Programs and scripts

### kvnode: a data node

```
kvnode --id n1 --port 8001 --peers 127.0.0.1:8001,127.0.0.1:8002,...
       [--host 127.0.0.1] [--fanout 2] [--rounds 3] [--gossip-ms 100] [--sync-ms 1000]
```

| Option | Default | Meaning |
|---|---|---|
| `--id` | `n1` | node name; it also breaks ties between writes with the same timestamp |
| `--port`, `--host` | 8001, 127.0.0.1 | where the node listens for RPCs |
| `--peers` | | all the nodes (its own address is skipped) |
| `--fanout` | 2 | peers each gossip round goes to |
| `--rounds` | 3 | gossip rounds a new update is sent for (0 = no gossip) |
| `--gossip-ms` | 100 | gossip interval |
| `--sync-ms` | 1000 | anti-entropy interval (0 = off) |

### kvlb: the load balancer

```
kvlb --nodes 127.0.0.1:8001,...,127.0.0.1:8005 [--port 8000] [--host 127.0.0.1] [--check-ms 500]
```

It forwards `get`, `put` and `delete` to the nodes in turn. If a node does
not answer, it is marked down and the same request goes to the next node,
so the client sees no error. A health check pings every node each
`--check-ms` and brings nodes back when they answer. The LB keeps no data.

### kv: the client

```
kv [--lb HOST:PORT | --port P] [--node HOST:PORT] [put KEY VALUE | get KEY | del KEY | status]
```

`--lb` defaults to 127.0.0.1:8000; `--port P` is short for
`--lb 127.0.0.1:P`. `--node` sends the request to one node directly.
`status` lists every node with up/down, key count and digest, and says
whether they all hold the same data.

**Interactive prompt.** Run `kv` with no command to get a `> ` prompt
and type the same commands, one per line:

```
$ build/kv --port 8000
gossipkv client, connected to 127.0.0.1:8000
commands:
  put KEY VALUE    write KEY (the value is the rest of the line)
  get KEY          read KEY; prints the value and the node that served it
  del KEY          delete KEY
  status           every node: up/down, number of keys, digest
  help             this list
  quit             leave (also exit, or Ctrl-D)

> put city Ha Noi
OK (node n1)
> get city
(nil)   (node n2)          <- n2 has not received it yet: weak consistency
> get city
Ha Noi   (node n3)
> quit
```

| Command | What it does | RPC sent |
|---|---|---|
| `put KEY VALUE` | write; the value may contain spaces | `put` |
| `get KEY` | read; prints `(nil)` if the serving node does not have it | `get` |
| `del KEY` | delete (leaves a tombstone that spreads like a write) | `delete` |
| `status` | every node's state, key count and digest | `nodes` to the LB, `stats` to each node |
| `help` | the command list | |
| `quit` / `exit` / Ctrl-D | leave | |

With `--node HOST:PORT` the prompt talks to that node instead of the LB.
When the input is not a terminal no prompt is printed, so a script can pipe
commands in: `printf 'put a 1\nget a\n' | build/kv`.

### kvbench: measurements

```
kvbench fill        --lb A --keys N [--clients C]                 write key:0 .. key:N-1
kvbench load        --lb A --clients C --seconds S [--reads 0.5]  throughput and latency
kvbench stale       --lb A --delays 0,10,50,... [--samples N]     stale reads vs delay
kvbench propagation --nodes A,B,... [--keys N]                    time until every node has a write
kvbench recovery    --nodes A,B,... --node X                      a restarted node catching up
kvbench conflict    --nodes A,B,... [--keys N]                    simultaneous writes to every node
```

Each prints a summary. With `--out FILE --label L` it also appends CSV rows,
which is how `run_experiments.sh` uses it.

### Scripts

| Command | What it does |
|---|---|
| `scripts/cluster.sh start [N] [node options]` | N nodes (default 5) on ports 8001.., the LB on 8000; node options go to every node, e.g. `start 7 --fanout 3` |
| `scripts/cluster.sh stop` | stop everything |
| `scripts/cluster.sh status` | same as `kv status` |
| `scripts/cluster.sh kill I` | crash node I (SIGKILL) |
| `scripts/cluster.sh pause I` / `resume I` | freeze / unfreeze node I (SIGSTOP / SIGCONT) |
| `scripts/cluster.sh restart I` | start node I again, empty |
| `scripts/check.sh [quick]` | build and test (section 1) |
| `scripts/run_experiments.sh [all\|e1..e5\|plots]` | experiments (section 8) |
| `scripts/plot.py [DIR]` | figures from the experiment CSV files |

`cluster.sh` reads `BUILD_DIR` (default `build`), `RUN_DIR` (`.cluster`,
where logs and PID files go) and `BASE_PORT` (8000).

## 4. How it works

### Data and versions

Each node keeps every key in memory with a **version**: a timestamp and the
id of the node that accepted the write. A delete is stored as a
**tombstone** (a version with no value), so that it can win against older
writes that are still travelling.

When a node receives an entry, it keeps it only if its version is
**higher**: a later timestamp, or the same timestamp and a higher node id.
This is **last-writer-wins**. Because every node applies the same rule,
the order in which updates arrive does not matter. Once every node has
seen the same updates, all of them hold the same value for every key.

The timestamp is a **hybrid clock**: wall-clock milliseconds, but always
greater than any timestamp the node has already seen. So a write that
happens after another one (for example, read a value, then overwrite it)
gets a higher version even if node clocks differ a little.

### Write path

1. The client calls `put(key, value)` on the load balancer.
2. The LB forwards it to the next node that is up.
3. That node stamps the write with a new version, stores it, answers `OK`,
   and remembers the update as a **rumor**.

The client is answered before any other node knows about the write, so the
other nodes catch up later. That is the weak consistency.

### Propagation 1: gossip

Every `gossip-ms` (100 ms), each node sends **all its current rumors** to
`fanout` (2) peers chosen at random. A rumor is sent in `rounds` (3)
rounds and then dropped. When a peer receives an update that is new to it,
the update becomes that peer's rumor too, so it spreads like an epidemic.
The number of nodes that know it roughly triples per round, and with 5
nodes every node usually has it after one or two rounds (E1). An update
the peer already had is not spread again, so gossip stops by itself.

A peer that does not answer a gossip call within 300 ms is left out of
gossip for 2 s. A frozen node (SIGSTOP, a hung machine) accepts
connections but never answers, so without this every call to it would
wait for the timeout. With one of 5 nodes frozen, the time until the other
four have a write stays at a median of 133 ms; without the skip it was
988 ms. The frozen node is caught up by anti-entropy once it wakes.

### Propagation 2: anti-entropy

Gossip can miss a node: it was down, frozen, or simply never picked. So
every `sync-ms` (1 s) each node also **compares its data with one random
peer**:

1. Keys are hashed into 64 buckets. For each bucket, the node keeps a
   digest: the XOR of the fingerprints (FNV-1a hash) of its entries. The
   digest is updated on every change, so it costs nothing to keep.
2. The node asks the peer for its 64 bucket digests (`digest` RPC).
3. For every bucket whose digest differs, the two nodes swap all entries of
   that bucket (`sync` RPC) and both keep the newer version of each key.

A node restarted empty differs in every bucket and gets everything in its
first exchange (E3). Two nodes with the same data exchange only 64 short
digests.

### Load balancer

The LB keeps the list of nodes and an up/down flag for each. Each request
starts at the next node in turn (round-robin), skipping nodes marked down.
If the chosen node does not answer within 1 s, it is marked down and the
request goes to the next one. The client sees an error only if no node
answers at all. Every 500 ms a health check pings each node, so a
recovered node gets requests again.

### Threads and locking

- **RPC server:** one thread per connection.
- **Each node:** two background threads, one for gossip and one for
  anti-entropy. Every node's data is protected by one mutex, and no network
  call is made while holding it.
- **Load balancer:** one connection to each node per serving thread, plus
  the health-check thread.

## 5. The RPC protocol

A call sends a method name and a list of string arguments, and gets back a
status and a list of strings. On the wire both are one **frame**:

```
u32 frame length | u32 count | count × (u32 length | bytes)        all integers big-endian
request = [method, arg, ...]     reply = ["ok", value, ...]  or  ["err", message]
```

A connection carries any number of calls, one after another. `rpc::Client`
keeps its connection open and opens a new one after an error.

| Method | Served by | Arguments → result |
|---|---|---|
| `get` | node, LB | key → found (1/0), value, node id |
| `put` | node, LB | key, value → node id |
| `delete` | node, LB | key → node id |
| `nodes` | LB | → address, up (1/0), address, up, ... |
| `ping` | node | → node id |
| `gossip` | node | entries → (nothing). An entry is 5 strings: key, value, deleted, timestamp, origin |
| `digest` | node | → 64 bucket digests (hex) |
| `sync` | node | count, bucket ids, the caller's entries of those buckets → our entries of those buckets |
| `stats` | node | → id, live keys, entries with tombstones, hash of all digests |

## 6. Running on several machines

Run one node per machine with `--host` set to its own address, and the same
`--peers` list everywhere. Then run the LB anywhere:

```sh
# on 192.168.1.11 .. 192.168.1.15 (node 1 shown)
kvnode --id n1 --host 192.168.1.11 --port 8001 \
       --peers 192.168.1.11:8001,192.168.1.12:8001,192.168.1.13:8001,192.168.1.14:8001,192.168.1.15:8001
# on the LB machine
kvlb --host 0.0.0.0 --port 8000 --nodes 192.168.1.11:8001,192.168.1.12:8001,...,192.168.1.15:8001
# on a client
kv --lb 192.168.1.10:8000 put hello world
```

There is no authentication or encryption: use a trusted network only.

## 7. Tests

`./build/kv_tests` runs 18 tests (`tests/tests.cpp`, a small self-written
runner). The cluster tests start real nodes and a load balancer in the test
process, each on a free port.

| Test | Checks |
|---|---|
| `fnv1a_reference_values`, `bucket_in_range` | hashing |
| `rpc_frame_round_trip`, `entry_wire_round_trip`, `rpc_errors_are_reported` | RPC framing (1 MiB and binary values), entry encoding, unknown method / unreachable node |
| `last_writer_wins_order`, `digest_independent_of_arrival_order`, `clock_moves_past_seen_timestamps` | conflict rule, digests, hybrid clock |
| `put_get_delete_through_lb`, `lb_spreads_requests_over_nodes` | client API through the LB, round-robin |
| `write_reaches_every_node_by_gossip`, `reads_can_be_stale`, `dead_peer_does_not_stop_gossip`, `frozen_peer_does_not_slow_gossip` | propagation and weak consistency, with a dead or a frozen (never answering) peer |
| `concurrent_writes_converge_to_one_value`, `delete_wins_over_older_put` | convergence after conflicts and deletes |
| `lb_skips_a_dead_node`, `restarted_node_catches_up_by_anti_entropy` | failures |

## 8. Experiments

```sh
scripts/run_experiments.sh all               # everything + figures, about 25 minutes (E2 alone: 20)
scripts/run_experiments.sh e2                # one experiment
RUNS=5 RESULTS_DIR=/tmp/r scripts/run_experiments.sh e3
```

The experiments use their own cluster on ports 8100+ and write CSV files
and PNG figures to `results/`.

| | Question | Setup | Output |
|---|---|---|---|
| E1 | How long until every node has a write? | write on one node, poll all nodes; 5 / 7 / 9 nodes with fanout 2, and fanout 1 / 2 / 3 with 5 nodes; 50 writes each | `e1_propagation.csv`, `e1_propagation_cdf.png`, `e1_propagation_all.png` |
| E2 | How often is a read stale? | write through the LB, wait d ms, read through the LB (lands on another node); gossip interval 50 / 100 / 200 ms | `e2_stale.csv`, `e2_stale.png` |
| E3 | How fast does a node restarted empty catch up? | 100,000 keys, kill node 5, write 20,000 more, restart it; anti-entropy every 0.5 / 1 / 2 s | `e3_recovery.csv`, `e3_recovery.png` |
| E4 | Throughput and latency through the LB | 5 and 9 nodes, 1 to 64 clients, 50 % reads | `e4_load.csv`, `e4_throughput.png`, `e4_latency.png` |
| E5 | Do conflicting writes converge? | all 5 nodes write the same 10,000 keys at the same time, each with its own value | `e5_conflict.csv`, `e5_conflict.png` |

Results of one run of `all` (`RUNS=3`), every process on one machine:

**E1, propagation.** Time until the last node has a write, over 50 writes:

| nodes, fanout | median | p95 | max |
|---|---|---|---|
| 5, fanout 2 (default) | 114 ms | 231 ms | 277 ms |
| 7, fanout 2 | 163 ms | 289 ms | 355 ms |
| 9, fanout 2 | 193 ms | 298 ms | 409 ms |
| 5, fanout 1 | 265 ms | 982 ms | 1024 ms |
| 5, fanout 3 | 112 ms | 178 ms | 190 ms |

The time grows slowly with the number of nodes (each gossip round reaches
about three times as many). With fanout 1, gossip sometimes misses a node
and anti-entropy (every 1 s) has to deliver it, hence the 1 s tail.

**E2, stale reads.** Share of reads through the LB that miss a write made d
ms earlier (200 reads each):

| delay | gossip 50 ms | gossip 100 ms | gossip 200 ms |
|---|---|---|---|
| 0 ms | 100 % | 100 % | 100 % |
| 20 ms | 70 % | 89 % | 96 % |
| 50 ms | 34 % | 71 % | 83 % |
| 100 ms | 1.5 % | 22 % | 60 % |
| 200 ms | 0 % | 2 % | 23 % |
| 500 ms | 0 % | 0 % | 0.5 % |

A read right after a write always lands on another node (round-robin), and
that node does not have it yet. After one or two gossip intervals almost
every read is fresh. A shorter interval means fresher reads but more
messages.

**E3, recovery.** A node restarted empty, while the others hold 120,000
keys:

| anti-entropy every | time until it has all data (3 runs) |
|---|---|
| 0.5 s | 0.26, 0.42, 0.52 s |
| 1 s | 0.27, 0.86, 1.12 s |
| 2 s | 1.89, 2.09, 2.12 s |

The figure shows two steps. First, gossip delivers the last writes that
are still being spread (10,000–25,000 keys). Then the first anti-entropy
exchange copies everything else at once, so recovery takes at most one
sync interval plus the transfer.

**E4, load.** Through the LB, 50 % reads, 100,000 keys:

| clients | 5 nodes ops/s | p99 | 9 nodes ops/s | p99 |
|---|---|---|---|---|
| 1 | 11,935 | 0.39 ms | 9,524 | 0.88 ms |
| 4 | 26,443 | 2.6 ms | 22,597 | 3.4 ms |
| 16 | 45,243 | 8.6 ms | 30,691 | 8.9 ms |
| 64 | 49,137 | 17.5 ms | 44,847 | 21.0 ms |

More nodes do not add throughput here: every node applies every write, and
all processes share the CPU of one machine, with the LB as the hop every
request takes.

**E5, conflicts.** All 5 nodes wrote the same 10,000 keys at once: all nodes
agreed after 81, 213 and 236 ms, with one value per key everywhere (0
sampled keys differ).


All processes run on one machine, so absolute numbers depend on it. The
shapes (how time grows with nodes, how staleness falls with delay) are the
point.

## 9. Limits

- **Capacity does not scale:** every node stores everything and applies
  every write, so adding nodes adds read capacity and fault tolerance, not
  space or write capacity. Sharding (the reference) fixes that, at the cost
  of routing and resharding.
- **Weak consistency:** a read can return an old value for a short while,
  and of two concurrent writes to one key, one silently wins (the one with
  the later timestamp). There are no transactions and no read-your-writes
  guarantee, because the next request may go to another node.
- **Data only in memory:** a restarted node gets its data back from its
  peers, but if every node stops, the data is gone.
- **Static membership:** the node list is fixed at start. Tombstones are
  never removed.
- **The load balancer is a single point of failure:** run two behind DNS or a
  virtual IP if that matters.
- No authentication, no TLS.

## 10. Source layout

```
src/common.*     clocks, FNV-1a, buckets, Entry (value + version), wire format of entries
src/rpc.*        RPC layer: frames, thread-per-connection server, client
src/node.*       data node: storage, last-writer-wins, gossip, anti-entropy, RPC methods
src/lb.*         load balancer: round-robin, failover to the next node, health check
src/options.h    command-line parsing, signal handling
src/kvnode.cpp   kvnode    src/kvlb.cpp   kvlb    src/kv.cpp   kv    src/kvbench.cpp   kvbench
tests/tests.cpp  test runner and the 18 tests
scripts/         cluster.sh, check.sh, run_experiments.sh, plot.py
```
