# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import fcntl
import json
import os
import re
import tempfile
import time

from ducktape.mark import matrix
from ducktape.mark.resource import cluster
from ducktape.services.service import Service
from ducktape.tests.test import Test
from ducktape.utils.util import wait_until

from kafkatest.services.kafka import KafkaService, quorum
from kafkatest.version import DEV_BRANCH


# The file that a test of this module locks while it uses the machine. ducktape runs every test in a process of its
# own on the host that runs ducktape, and starts as many tests at the same time as the cluster has nodes for.
MACHINE_LOCK = os.path.join(tempfile.gettempdir(), "multi-producer-partition-count-latency.lock")
# The locked file of this process. Nothing unlocks it: the lock ends with the process of the test, which is after
# the brokers have been stopped and their logs have been collected.
machine_lock = None


class ClientHosts(Service):
    """The nodes on which the test runs the command line clients: a consumer has a node of its own, the producers
    share theirs when there are more producers than nodes for them."""

    ROOT = "/mnt/partition_count_latency"

    logs = {
        "command_line_output": {
            "path": ROOT,
            "collect_default": True}
    }

    def __init__(self, context, num_nodes):
        super(ClientHosts, self).__init__(context, num_nodes=num_nodes)

    def start_node(self, node):
        node.version = DEV_BRANCH
        node.account.ssh("mkdir -p %s" % ClientHosts.ROOT, allow_fail=False)

    def stop_node(self, node):
        for java_class in ("ConsoleConsumer", "ProducerPerformance"):
            node.account.kill_java_processes(java_class, clean_shutdown=False, allow_fail=True)
        # The pattern does not match the command line of the shell that runs pkill.
        node.account.ssh("pkill -f 'resource-watch[.]sh'", allow_fail=True)

    def clean_node(self, node):
        self.stop_node(node)
        node.account.ssh("rm -rf %s" % ClientHosts.ROOT, allow_fail=True)


# Reads the lines that a console consumer prints for its records, "CreateTime:<milliseconds>", and counts for each
# second in which records were created how many of them arrived after how many milliseconds. The counts are
# appended to a file every second as lines of "<second of creation> <milliseconds> <records>". The milliseconds
# are exact below 100 and are rounded down to two digits above.
LATENCY_RECORDER = """
import collections, sys, threading, time

counts = collections.Counter()
lock = threading.Lock()

def write():
    out = open(sys.argv[1], "a")
    while True:
        time.sleep(1)
        with lock:
            lines = ["%d %d %d" % (second, ms, records) for (second, ms), records in counts.items()]
            counts.clear()
        if lines:
            out.write("\\n".join(lines) + "\\n")
            out.flush()

threading.Thread(target=write, daemon=True).start()
for line in sys.stdin:
    if not line.startswith("CreateTime:"):
        continue
    try:
        created = int(line[11:])
    except ValueError:
        continue
    ms = max(0, int(time.time() * 1000) - created)
    digits = len(str(ms))
    if digits > 2:
        ms -= ms % 10 ** (digits - 2)
    with lock:
        counts[(created // 1000, ms)] += 1
time.sleep(2)
"""

# What the flight recorder of a broker records while the producers run: where its threads execute, and where they
# wait for a lock or are parked for a millisecond or longer.
FLIGHT_RECORDER_SETTINGS = """<?xml version="1.0" encoding="UTF-8"?>
<configuration version="2.0" label="Request handling" description="Execution samples and waits of a broker">
  <event name="jdk.ExecutionSample">
    <setting name="enabled">true</setting>
    <setting name="period">10 ms</setting>
  </event>
  <event name="jdk.NativeMethodSample">
    <setting name="enabled">true</setting>
    <setting name="period">20 ms</setting>
  </event>
  <event name="jdk.JavaMonitorEnter">
    <setting name="enabled">true</setting>
    <setting name="stackTrace">true</setting>
    <setting name="threshold">1 ms</setting>
  </event>
  <event name="jdk.ThreadPark">
    <setting name="enabled">true</setting>
    <setting name="stackTrace">true</setting>
    <setting name="threshold">1 ms</setting>
  </event>
</configuration>
"""

# Appends every few seconds the counters that tell which resource of the machine is short: those of the host,
# which a container reads from /proc (CPU time, load, pressure, memory, reclaim), and those of the container that
# the script runs in (CPU time, pressure, memory). Each line is the name of the file and a line of it. The
# arguments are the output file, the seconds between two samples and the seconds after which the script ends.
RESOURCE_WATCH = """#!/bin/bash
out=$1
interval=$2
end=$(( $(date +%s) + $3 ))
files=""
for f in /proc/stat /proc/loadavg /proc/meminfo /proc/vmstat /proc/pressure/cpu /proc/pressure/memory \\
         /proc/pressure/io /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/cpu.pressure /sys/fs/cgroup/memory.current \\
         /sys/fs/cgroup/memory.stat /sys/fs/cgroup/memory.pressure /sys/fs/cgroup/memory.events \\
         /sys/fs/cgroup/io.pressure; do
    cat "$f" > /dev/null 2>&1 && files="$files $f"
done
while [ "$(date +%s)" -lt "$end" ]; do
    echo "#sample $(date +%s.%N)"
    awk '
      FILENAME == "/proc/stat" && $1 != "cpu" { next }
      FILENAME == "/proc/meminfo" && $1 !~ /^(MemTotal|MemFree|MemAvailable|AnonPages|Cached|Shmem|Slab):$/ { next }
      FILENAME == "/proc/vmstat" && $1 !~ /^(pgscan_kswapd|pgscan_direct|pgmajfault|oom_kill|pgpgin|pgpgout)$/ { next }
      FILENAME == "/sys/fs/cgroup/memory.stat" && $1 !~ /^(anon|file|kernel|shmem)$/ { next }
      { print FILENAME, $0 }' $files
    sleep "$interval"
done >> "$out" 2>&1
"""

# A line that the producer performance tool prints for each reporting interval, and the line of its totals.
PRODUCER_WINDOW = re.compile(r"^(\d+) records sent, ([\d.]+) records/sec \([\d.]+ MB/sec\), "
                             r"([\d.]+) ms avg latency, ([\d.]+) ms max latency\.\s*$")
PRODUCER_TOTAL = re.compile(r"^(\d+) records sent, ([\d.]+) records/sec \([\d.]+ MB/sec\), "
                            r"([\d.]+) ms avg latency, ([\d.]+) ms max latency, "
                            r"(\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99.9th\.\s*$")
# The line of the totals of the records that a producer has sent after those of its warm-up.
PRODUCER_STEADY_TOTAL = re.compile(r"^(\d+) steady state records sent, ([\d.]+) records/sec \([\d.]+ MB/sec\), "
                                   r"([\d.]+) ms avg latency, ([\d.]+) ms max latency, "
                                   r"(\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99.9th\.\s*$")
# The line that a producer prints when it reports for the first time on the records after those of its warm-up.
PRODUCER_STEADY = "In steady state."
PRODUCER_METRIC = re.compile(r"^(\S+?):(\S+?):\{(.*?)\}\s+:\s+(\S+)\s*$")


class PartitionCountLatencyMeasurement(Test):
    """
    A measurement, not a test to merge: what does the same traffic of several producers take as the topic gets
    more partitions, from tens to tens of thousands? This class holds the measurement. The classes below it are
    the tests, one for each kind of application that sends the traffic.

    Each partition count is a test of its own, with its own brokers. The producers send the same keyed traffic at
    the same time, an equal part of it each, to a topic that has all of its partitions from the start, while a
    consumer group of each group protocol reads the topic. The producers run with the default configuration
    except for acks=all and the compression. A test can let the producers run a second time with a larger
    buffer.memory from 2000 partitions on, where the default holds no more than one batch for each partition, so
    that the brokers and not the buffer of the producers limit the traffic.

    A producer that does not deliver its records is not waited for: every run of the producers starts with a
    short run that tells how much the brokers deliver, and the run that is measured sends as many records as fit
    in its time at that rate. A producer that still runs when its time is over is stopped, and then only the
    numbers that it printed while it ran are kept.

    A test can instead measure a run while its producers send: each producer first sends records that are not
    measured, in the same process, and then the test measures for a fixed time, during which every producer
    still sends. What the brokers delivered in that time and how long the records took is then what the
    consumers counted for the records that were created in it. The numbers that the producers print cover
    more than that time, among it the end of the run, in which the producers only empty their buffers.

    Around each measured run the test saves, for every broker, the request metrics, the CPU time of each thread
    and the counters of its container, and it records one broker with the flight recorder. The test returns
    what the producers and the consumers measured. The files of the brokers are collected with their logs.

    To tell which resource of the machine is short, a script on every node records every few seconds the CPU time,
    the memory and the pressure of the host and of the container of the node, and the snapshots of the brokers
    hold for each thread how long it waited for a CPU.

    The tests of two partition counts would measure each other if they ran at the same time, and ducktape starts
    as many tests as the cluster has nodes for. Each test therefore locks a file on the host of ducktape before it
    starts its brokers, and keeps the lock until its process ends. The largest partition count is a test method of
    its own, so that it can run apart from the others: a host that it brings down takes the results of every test
    of the same session with it.
    """

    TOPIC = "orders"
    REPLICATION_FACTOR = 3
    # The index files of a partition are 64 KB long instead of 10 MB. On the machine of the earlier runs a write
    # to an index that was not in memory brought megabytes of the file into the page cache, and the memory did not
    # hold the index files of 2000 partitions. The length is the same for every partition count.
    INDEX_BYTES = 64 * 1024
    # A controller writes at most 10000 records for one request, and each new partition is a record.
    PARTITIONS_PER_REQUEST = 5000

    NUM_PRODUCERS = 4
    # The nodes of the producers. The producers are spread evenly over them.
    PRODUCER_NODES = 4
    # The traffic of all producers together.
    RECORDS_PER_SEC = 40000
    RECORD_SIZE = 200
    COMPRESSION_TYPE = "zstd"
    KEY_RANGE = 1000000
    # From this many partitions on, the default buffer.memory of 32 MB holds no more than one batch of the default
    # batch.size of 16 KB for each partition, and the producers also run with a larger buffer.
    LARGE_BUFFER_FROM_PARTITIONS = 2000
    # Whether the producers run with the larger buffer at all.
    WITH_LARGE_BUFFER = True
    LARGE_BUFFER_MEMORY = 512 * 1024 * 1024
    # The heap of a producer with the large buffer. The default heap of the producer performance tool is as large
    # as the large buffer. Besides its part of buffer.memory, a batch that still takes records holds the buffers
    # of its zstd stream, about 145 KB of heap, and with keyed records every partition has such a batch: for 20000
    # partitions that is about 3 GB.
    LARGE_BUFFER_HEAP = "-Xmx6G"
    # A host with less memory than this does not hold four such producers next to the brokers. There the
    # producers keep the heap of the earlier runs, with which they run out of memory at 20000 partitions.
    LARGE_BUFFER_HEAP_MIN_HOST_KB = 48 * 1024 * 1024
    LARGE_BUFFER_HEAP_OF_SMALL_HOST = "-Xmx1G"

    # The first run of the producers: the brokers compile the code that handles the records, every partition gets
    # its first records, and the run tells how many records the brokers deliver in a second.
    WARM_UP_SEC = 15
    WARM_UP_TIMEOUT_SEC = 60
    # How long the measured run takes when the brokers deliver the traffic, how long it is planned to take when
    # they deliver less, and when its producers are stopped.
    MEASURE_SEC = 30
    SATURATED_MEASURE_SEC = 60
    MEASURE_TIMEOUT_SEC = 150
    MIN_RECORDS_PER_PRODUCER = 5000
    # A producer that has just started takes CPU time to load and compile its code. A test can let each producer
    # of a measured run first send the records of this many seconds, which are not measured, in the same process.
    # The run is then measured for MEASURE_SEC while the producers send.
    PROCESS_WARM_UP_SEC = 0
    # The records that the default buffer of a producer holds when the brokers do not deliver: buffer.memory has
    # room for 2048 batches of the default batch.size, and with keys over thousands of partitions a batch has
    # little more than one record. A producer has "sent" this many records before the brokers have delivered any.
    BUFFERED_RECORDS = 2500
    # Starting the flight recorder holds the broker up for a moment: with it the latency of two to four seconds
    # of records was tens of times the usual one. A run that is measured while its producers send starts the
    # recorder this long before the state of the brokers is saved.
    RECORDER_SETTLE_SEC = 5
    # What saving the state of the three brokers takes at most; it took about seven seconds.
    SNAPSHOT_SEC = 12
    # How much longer than the time that is measured the producers of such a run send when the brokers deliver
    # the traffic.
    SENDING_MARGIN_SEC = 20

    GROUP_PROTOCOLS = ["classic", "consumer"]
    CONSUMERS_PER_GROUP = 2
    # How long the brokers get after the partitions are created and between two runs of the producers.
    SETTLE_SEC = 15
    # How long the consumers get to receive the records of producers that have ended.
    CONSUME_TIMEOUT_SEC = 60

    # ducktape gives up on a test after 30 minutes and then collects no logs. The test stops starting new runs when
    # this much time has passed since its brokers were started, and shortens its timeouts to what is left.
    TIME_BUDGET_SEC = 23 * 60
    # What the runs of one configuration of the producers take at most.
    CONFIGURATION_SEC = 420
    MIN_TIMEOUT_SEC = 20
    # How often the script on each node records the counters of the host and of its container.
    RESOURCE_WATCH_SEC = 5

    PRODUCER_METRICS = [
        "batch-size-avg",
        "records-per-request-avg",
        "compression-rate-avg",
        "request-rate",
        "request-size-avg",
        "record-queue-time-avg",
        "request-latency-avg",
        "bufferpool-wait-ratio",
        "produce-throttle-time-avg",
        "record-retry-rate",
    ]

    # The default heap of 1 GB is small for a broker with 20000 partitions. The host has 32 GB for all brokers and
    # clients and for what the build has left running, so the heap is not larger than this.
    BROKER_HEAP = "-Xms2G -Xmx2G"
    # With these options the flight recorder names the line that a thread executes. Without them it names the next
    # line at which the compiled code can stop the thread.
    JVM_OPTIONS = "-XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints"

    # The memory, CPU and I/O counters of the container of a broker, and those of its host.
    SYSTEM_FILES = [
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory.stat",
        "/sys/fs/cgroup/memory.events",
        "/sys/fs/cgroup/memory.pressure",
        "/sys/fs/cgroup/cpu.stat",
        "/sys/fs/cgroup/io.stat",
        "/sys/fs/cgroup/io.pressure",
        "/proc/vmstat",
        "/proc/meminfo",
        "/proc/loadavg",
    ]

    JMX_OBJECT_NAMES = [
        "kafka.network:type=RequestMetrics,name=*,request=Produce",
        "kafka.network:type=RequestMetrics,name=*,request=FetchFollower",
        "kafka.network:type=RequestMetrics,name=*,request=FetchConsumer",
        "kafka.network:type=RequestMetrics,name=*,request=OffsetCommit",
        "kafka.network:type=RequestChannel,name=*",
        "kafka.network:type=SocketServer,name=*",
        "kafka.server:type=KafkaRequestHandlerPool,name=*",
        "kafka.server:type=DelayedOperationPurgatory,name=*,delayedOperation=*",
        "kafka.server:type=ReplicaManager,name=*",
    ]

    def __init__(self, test_context):
        super(PartitionCountLatencyMeasurement, self).__init__(test_context=test_context)
        self.kafka = KafkaService(test_context, num_nodes=3, zk=None, controller_num_nodes_override=1,
                                  extra_kafka_opts="%s %s" % (self.BROKER_HEAP, self.JVM_OPTIONS))
        # The controller keeps its default heap.
        if self.kafka.isolated_controller_quorum is not None:
            self.kafka.isolated_controller_quorum.extra_kafka_opts = self.JVM_OPTIONS
        # Debug logging would dominate the CPU time of the brokers.
        self.kafka.log_level = "INFO"
        self.clients = ClientHosts(test_context,
                                   self.PRODUCER_NODES + len(self.GROUP_PROTOCOLS) * self.CONSUMERS_PER_GROUP)
        self.runs = []
        self.deadline = time.time() + self.TIME_BUDGET_SEC
        self.large_buffer_heap = None

    def setUp(self):
        self._wait_for_the_machine()
        self.deadline = time.time() + self.TIME_BUDGET_SEC
        self.kafka.start()
        self.clients.start()
        self._start_resource_watch()

    def teardown(self):
        self._stop_resource_watch()
        # A clean shutdown takes long with this many partitions and adds nothing to the test.
        self.clients.stop()
        for node in self.kafka.nodes:
            self.kafka.stop_node(node, clean_shutdown=False, timeout_sec=60)
        self.kafka.stop()

    def _measure(self, partitions):
        for node in self.kafka.nodes:
            node.account.create_file(self._flight_recorder_settings(), FLIGHT_RECORDER_SETTINGS)
        results = {"partitions": partitions, "producers": self.NUM_PRODUCERS, "runs": self.runs}
        results["topic_creation_sec"] = self._create_topic(partitions)
        self.logger.info("Created %d partitions in %.1f seconds" % (partitions, results["topic_creation_sec"]))
        self._save_environment()
        self._log_memory("after the topic was created")
        self._start_consumer_groups()
        time.sleep(self.SETTLE_SEC)

        configurations = [("default", None)]
        if self.WITH_LARGE_BUFFER and partitions >= self.LARGE_BUFFER_FROM_PARTITIONS:
            configurations.append(("large buffer", self.LARGE_BUFFER_MEMORY))
        for producer, buffer_memory in configurations:
            if self._remaining() < self.CONFIGURATION_SEC:
                self.logger.warn("Only %d seconds are left, the producers do not run with the %s configuration" %
                                 (self._remaining(), producer))
                results["skipped"] = results.get("skipped", []) + [producer]
                continue
            target = self.RECORDS_PER_SEC // self.NUM_PRODUCERS
            warm_up = self._produce(partitions, "%s warm-up" % producer, target * self.WARM_UP_SEC,
                                    self.WARM_UP_TIMEOUT_SEC, buffer_memory=buffer_memory)
            self._wait_for_consumers(warm_up)
            self._log_memory("after the warm-up of the %s producers" % producer)
            time.sleep(self.SETTLE_SEC)
            if self.PROCESS_WARM_UP_SEC > 0:
                run = self._measure_while_sending(partitions, producer, self._records_to_measure(warm_up),
                                                  self.MEASURE_TIMEOUT_SEC, buffer_memory,
                                                  self._records_to_warm_up(warm_up))
            else:
                run = self._produce(partitions, producer, self._records_to_measure(warm_up),
                                    self.MEASURE_TIMEOUT_SEC, buffer_memory=buffer_memory, measure=True)
            self._wait_for_consumers(run)
            self._log_memory("after the %s producers" % producer)

        self.logger.info("Results:\n%s" % json.dumps(results, indent=2, sort_keys=True))
        return results

    # ---- time

    def _wait_for_the_machine(self):
        """
        Wait until no other test of this module uses the machine, and keep the others out until the process of
        this test ends. A test that waits has its nodes but has started nothing on them.
        """
        global machine_lock
        if machine_lock is not None:
            # A second run of the test in the same process.
            return
        start = time.time()
        try:
            lock = open(MACHINE_LOCK, "w")
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except (IOError, OSError):
                self.logger.info("Another test measures on this machine, waiting for it to end")
                fcntl.flock(lock, fcntl.LOCK_EX)
            machine_lock = lock
            self.logger.info("Has the machine for itself after %.1f seconds" % (time.time() - start))
        except (IOError, OSError) as e:
            self.logger.warn("Cannot lock %s, another test may run at the same time: %s" % (MACHINE_LOCK, e))

    def _remaining(self):
        """The seconds that are left before the test stops starting new runs."""
        return self.deadline - time.time()

    def _bounded(self, timeout_sec):
        """A timeout that is not longer than the time that the test has left."""
        return int(max(self.MIN_TIMEOUT_SEC, min(timeout_sec, self._remaining())))

    # ---- nodes

    @property
    def producer_nodes(self):
        return self.clients.nodes[:self.PRODUCER_NODES]

    @property
    def consumer_nodes(self):
        return self.clients.nodes[self.PRODUCER_NODES:]

    def _producers(self):
        """The node and the index of each producer."""
        return [(self.producer_nodes[index % self.PRODUCER_NODES], index) for index in range(self.NUM_PRODUCERS)]

    def _by_node(self, producers, items):
        """Each node of the producers with the items of its producers, of one item for each producer."""
        of_nodes = [[] for _ in self.producer_nodes]
        for (_, index), item in zip(producers, items):
            of_nodes[index % self.PRODUCER_NODES].append(item)
        return [(node, of_node) for node, of_node in zip(self.producer_nodes, of_nodes) if of_node]

    def _script(self, name):
        return self.kafka.path.script(name, self.kafka.nodes[0])

    def _capture(self, node, cmd, allow_fail=False):
        self.logger.debug("Running on %s: %s" % (node.account.hostname, cmd))
        return "".join(node.account.ssh_capture(cmd, allow_fail=allow_fail))

    def _numbers(self, node, cmd):
        """The numbers that a command prints, one on each line. Lines that are no number are left out."""
        numbers = []
        for line in self._capture(node, cmd, allow_fail=True).split():
            try:
                numbers.append(float(line))
            except ValueError:
                continue
        return numbers

    def _int(self, node, cmd):
        """The number that a command prints last, or 0 if it prints none."""
        numbers = self._numbers(node, cmd)
        if not numbers:
            self.logger.warn("No number in the output of %s on %s" % (cmd, node.account.hostname))
            return 0
        return int(numbers[-1])

    def _client_time(self):
        """
        The time in seconds on a node of the clients. The producers stamp the records and the consumers time their
        arrival with the clock of their nodes, which are containers of one host.
        """
        return int(self._capture(self.clients.nodes[0], "date +%s").strip())

    # ---- topic

    def _topics(self, arguments, allow_fail=False):
        return self._capture(self.clients.nodes[0], "%s --bootstrap-server %s %s" %
                             (self._script("kafka-topics.sh"), self.kafka.bootstrap_servers(), arguments),
                             allow_fail=allow_fail)

    def _create_topic(self, partitions):
        """
        Create the topic with all of its partitions, some thousands at a time, and wait until every broker has
        the files of every partition and every partition has all of its replicas in sync. Returns the seconds
        that this took.
        """
        start = time.time()
        created = min(partitions, self.PARTITIONS_PER_REQUEST)
        self._topics("--create --topic %s --partitions %d --replication-factor %d "
                     "--config min.insync.replicas=2 --config segment.index.bytes=%d" %
                     (self.TOPIC, created, self.REPLICATION_FACTOR, self.INDEX_BYTES))
        self._wait_for_partitions(created)
        while created < partitions:
            created = min(partitions, created + self.PARTITIONS_PER_REQUEST)
            self._topics("--alter --topic %s --partitions %d" % (self.TOPIC, created))
            self._wait_for_partitions(created)
            self.logger.info("%s has %d partitions after %.1f seconds" % (self.TOPIC, created, time.time() - start))
        try:
            wait_until(lambda: self._under_replicated_partitions() == 0, timeout_sec=self._bounded(180),
                       backoff_sec=5, err_msg="Partitions of %s are under replicated" % self.TOPIC)
        except Exception as e:
            self.logger.warn("%s, the producers start anyway" % e)
        return round(time.time() - start, 1)

    def _wait_for_partitions(self, partitions):
        """
        Wait until every broker has created the directory of every partition and has written the file with the
        topic id into it, which a broker does in the background after it has created the log.
        """
        for node in self.kafka.nodes:
            wait_until(lambda: self._partition_metadata_files(node) >= partitions, timeout_sec=self._bounded(600),
                       backoff_sec=2,
                       err_msg="Broker %s did not create the %d partitions of %s" %
                               (node.account.hostname, partitions, self.TOPIC))

    def _partition_metadata_files(self, node):
        return self._int(node, "find %s-* -mindepth 2 -maxdepth 2 -path '*/%s-*/partition.metadata' 2>/dev/null "
                               "| wc -l" % (KafkaService.DATA_LOG_DIR_PREFIX, self.TOPIC))

    def _under_replicated_partitions(self):
        described = self._topics("--describe --topic %s --under-replicated-partitions" % self.TOPIC, allow_fail=True)
        return len(re.findall(r"Partition: \d+", described))

    # ---- brokers

    def _broker_cpu_seconds(self):
        """The CPU time that the broker processes have used so far, as the sum of the brokers."""
        ticks = 0
        for node in self.kafka.nodes:
            pid = self.kafka.pids(node)[0]
            ticks += self._int(node, "awk '{print $14 + $15}' /proc/%s/stat" % pid)
        return ticks / 100.0

    def _broker_snapshot(self, label):
        """
        Saves for each broker the CPU time that each of its threads has used, the totals of its garbage collector
        and its request metrics, and from the kernel the page faults and the CPU time in user and kernel mode of
        each thread, the counters of the container, and how many files the broker has open and mapped. The files
        are collected with the logs of the brokers.
        """
        for node in self.kafka.nodes:
            pid = self.kafka.pids(node)[0]
            prefix = "%s/diag-%s" % (KafkaService.OPERATIONAL_LOG_INFO_DIR, label)
            cmd = "date +%%s.%%N > %s.time; " % prefix
            # One line for each thread, which starts with the id that jstack prints as nid.
            cmd += "cat /proc/%s/task/*/stat > %s.taskstat 2>/dev/null; " % (pid, prefix)
            # For each thread the nanoseconds that it ran and that it waited for a CPU, and its time slices.
            cmd += "grep -H . /proc/%s/task/*/schedstat > %s.schedstat 2>/dev/null; " % (pid, prefix)
            cmd += "{ for f in %s /proc/%s/io; do echo \"#file $f\"; cat $f; done; " % \
                   (" ".join(self.SYSTEM_FILES), pid)
            cmd += "echo '#file open files'; ls /proc/%s/fd | wc -l; " % pid
            cmd += "echo '#file mappings'; wc -l < /proc/%s/maps; } > %s.system 2>&1; " % (pid, prefix)
            cmd += "jstack %s | grep '^\"' > %s.threads 2>&1; jstat -gc %s > %s.gc 2>&1; " % (pid, prefix, pid, prefix)
            cmd += "%s org.apache.kafka.tools.JmxTool --jmx-url service:jmx:rmi:///jndi/rmi://127.0.0.1:%d/jmxrmi " \
                   "--one-time true --report-format properties --attributes Count,Mean,Value %s > %s.jmx 2>&1" % \
                   (self._script("kafka-run-class.sh"), self.kafka.jmx_port,
                    " ".join("--object-name '%s'" % name for name in self.JMX_OBJECT_NAMES), prefix)
            node.account.ssh(cmd, allow_fail=True)

    def _save_environment(self):
        """
        Saves for each broker what its container runs on: the kernel, the file system that holds its data, the
        limits of its cgroup and of its process, and the settings of the kernel for dirty pages and for reading
        ahead. The file is collected with its logs, and the lines that decide what the numbers of the test mean
        are logged as well.
        """
        for node in self.kafka.nodes:
            data = KafkaService.DATA_LOG_DIR_1
            pid = self.kafka.pids(node)[0]
            commands = [
                ("kernel", "uname -a; nproc"),
                ("file system of the data", "df -T %s; stat -f %s; findmnt -T %s" % (data, data, data)),
                ("mounts", "cat /proc/mounts"),
                ("user namespace", "cat /proc/self/uid_map"),
                ("cgroup", "cat /proc/self/cgroup; grep -H . /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.high "
                           "/sys/fs/cgroup/memory.swap.max /sys/fs/cgroup/cpu.max"),
                ("dirty pages and huge pages", "grep -H . /proc/sys/vm/dirty_* "
                                               "/sys/kernel/mm/transparent_hugepage/enabled"),
                # How much of a file the kernel reads around a page that a mapping misses.
                ("read ahead", "grep -H . /sys/block/*/queue/read_ahead_kb /sys/block/*/queue/optimal_io_size "
                               "/sys/block/*/queue/rotational /sys/class/bdi/*/read_ahead_kb; lsblk; "
                               "grep -H MemTotal /proc/meminfo"),
                ("limits", "cat /proc/%s/limits; grep -H . /proc/sys/vm/max_map_count" % pid),
                ("broker", "tr '\\0' ' ' < /proc/%s/cmdline; echo; java -version" % pid),
            ]
            script = "; ".join("echo '# %s'; %s" % (title, command) for title, command in commands)
            node.account.ssh("{ %s; } > %s/environment.txt 2>&1" % (script, KafkaService.OPERATIONAL_LOG_INFO_DIR),
                             allow_fail=True)
        node = self.kafka.nodes[0]
        summary = self._capture(node, "nproc; grep MemTotal /proc/meminfo; df -T %s | tail -1; "
                                      "grep -H . /sys/block/*/queue/read_ahead_kb /proc/sys/vm/max_map_count "
                                      "/sys/fs/cgroup/memory.max; grep 'open files' /proc/%s/limits" %
                                (KafkaService.DATA_LOG_DIR_1, self.kafka.pids(node)[0]), allow_fail=True)
        self.logger.info("The broker %s runs on:\n%s" % (node.account.hostname, summary))

    def _log_memory(self, when):
        """
        Log how much memory the host has left, how much the container of the first broker uses, and how much the
        container that runs ducktape uses, which no node of the test can see.
        """
        node = self.kafka.nodes[0]
        memory = self._capture(node, "grep -E '^(MemTotal|MemAvailable|Cached|Dirty|Slab|AnonPages):' /proc/meminfo "
                                     "| tr -s ' ' | tr '\\n' ' '; echo; echo \"container of the broker: "
                                     "$(cat /sys/fs/cgroup/memory.current) bytes, of which anon "
                                     "$(awk '/^anon / { print $2 }' /sys/fs/cgroup/memory.stat)\"", allow_fail=True)
        self.logger.info("Memory %s: %s" % (when, memory.strip()))
        try:
            with open("/sys/fs/cgroup/memory.current") as current, open("/sys/fs/cgroup/memory.stat") as stat, \
                    open("/sys/fs/cgroup/cpu.stat") as cpu:
                anon = [line.split()[1] for line in stat if line.startswith("anon ")]
                usage = [line.split()[1] for line in cpu if line.startswith("usage_usec ")]
                self.logger.info("Container of ducktape at %.3f %s: %s bytes, of which anon %s, CPU %s microseconds" %
                                 (time.time(), when, current.read().strip(), "".join(anon), "".join(usage)))
        except (IOError, OSError) as e:
            self.logger.debug("Cannot read the counters of the container of ducktape: %s" % e)

    # ---- resources of the machine

    def _watched_nodes(self):
        """Each node of the test, with the directory whose files are collected from it."""
        nodes = [(node, KafkaService.OPERATIONAL_LOG_INFO_DIR) for node in self.kafka.nodes]
        if self.kafka.isolated_controller_quorum is not None:
            nodes += [(node, KafkaService.OPERATIONAL_LOG_INFO_DIR)
                      for node in self.kafka.isolated_controller_quorum.nodes]
        return nodes + [(node, ClientHosts.ROOT) for node in self.clients.nodes]

    def _start_resource_watch(self):
        """
        Start on every node the script that records the counters of the host and of the container of the node.
        The files are collected with the logs of the node. The script ends on its own some time after the test
        has to be over, in case the test does not get to stop it.
        """
        for node, directory in self._watched_nodes():
            script = "%s/resource-watch.sh" % directory
            try:
                node.account.ssh("mkdir -p %s" % directory, allow_fail=True)
                node.account.create_file(script, RESOURCE_WATCH)
                node.account.ssh("nohup bash %s %s/resource-watch.txt %d %d > /dev/null 2>&1 < /dev/null &" %
                                 (script, directory, self.RESOURCE_WATCH_SEC, self.TIME_BUDGET_SEC + 600),
                                 allow_fail=True)
            except Exception as e:
                # The test measures the same without the counters of this node.
                self.logger.warn("Cannot record the resources on %s: %s" % (node.account.hostname, e))

    def _stop_resource_watch(self):
        for node, _ in self._watched_nodes():
            try:
                # The pattern does not match the command line of the shell that runs pkill.
                node.account.ssh("pkill -f 'resource-watch[.]sh'", allow_fail=True)
            except Exception as e:
                self.logger.warn("Cannot stop the recording of the resources on %s: %s" % (node.account.hostname, e))

    def _flight_recorder_settings(self):
        return "%s/request-handling.jfc" % KafkaService.OPERATIONAL_LOG_INFO_DIR

    def _flight_recorder(self, command):
        """Run a flight recorder command on the first broker. Its output is saved with the logs of the broker."""
        node = self.kafka.nodes[0]
        node.account.ssh("jcmd %s %s >> %s/flight-recorder.out 2>&1" %
                         (self.kafka.pids(node)[0], command, KafkaService.OPERATIONAL_LOG_INFO_DIR), allow_fail=True)

    # ---- producers

    def _records_to_measure(self, warm_up):
        """
        How many records each producer sends in the measured run: those of the time of the run when the brokers
        deliver the traffic, and otherwise what the brokers delivered in the warm-up in as many seconds as the
        run is planned to take.

        A run that is measured while its producers send is not sized by what the brokers delivered: a short run
        of producers that have just started tells too little for that. Each producer gets the records of the
        whole time at its full rate, so that it still sends when the time that is measured is over. When the
        brokers deliver less, it sends for longer and is stopped at its timeout.
        """
        target = self.RECORDS_PER_SEC // self.NUM_PRODUCERS
        if self.PROCESS_WARM_UP_SEC > 0:
            return target * (self.RECORDER_SETTLE_SEC + 2 * self.SNAPSHOT_SEC + self.MEASURE_SEC +
                             self.SENDING_MARGIN_SEC)
        delivered = warm_up["records_per_sec"] / self.NUM_PRODUCERS
        return int(min(target * self.MEASURE_SEC,
                       max(self.MIN_RECORDS_PER_PRODUCER, delivered * self.SATURATED_MEASURE_SEC)))

    def _records_to_warm_up(self, warm_up):
        """
        How many records each producer of the measured run sends before those that are measured: none, or those
        of the time of the warm-up in its process at the rate at which the brokers deliver, and those that its
        buffer takes before the brokers have delivered any.
        """
        if self.PROCESS_WARM_UP_SEC <= 0:
            return 0
        target = self.RECORDS_PER_SEC // self.NUM_PRODUCERS
        delivered = warm_up["records_per_sec"] / self.NUM_PRODUCERS
        return int(min(target, delivered) * self.PROCESS_WARM_UP_SEC) + self.BUFFERED_RECORDS

    def _measure_while_sending(self, partitions, producer, records_per_producer, timeout_sec, buffer_memory,
                               warm_up_records):
        """
        Run the producers at the same time and measure for MEASURE_SEC while every producer sends. Each producer
        first sends the records to warm up. When every producer is past them, the first broker is recorded with
        the flight recorder, and the state of the brokers is saved before and after the time that is measured.
        The producers then send the rest of their records or are stopped at their timeout.

        The run keeps the seconds from created_from to created_until, in which records were created under the
        full traffic, and what the producers printed, which is about all records after those of the warm-up.
        """
        name = "%d-%s" % (partitions, producer.replace(" ", "-"))
        timeout_sec = self._bounded(timeout_sec)
        run = {"partitions": partitions, "producers": self.NUM_PRODUCERS, "producer": producer,
               "records_requested": records_per_producer * self.NUM_PRODUCERS, "timeout_sec": timeout_sec,
               "warm_up_records_of_each_producer": warm_up_records}
        if buffer_memory is not None:
            run["producer_heap"] = self._large_buffer_heap()
        producers = self._producers()
        run["sent_from"] = self._client_time()
        started = time.time()
        outputs = self._start_producers(producers, name, records_per_producer, timeout_sec, buffer_memory,
                                        warm_up_records)
        self._wait_for_steady_state(producers, outputs, timeout_sec)
        # A producer counts a record that is in its buffer as sent. When the brokers deliver less than was
        # expected, the producers are past the records to warm up before the time of the warm-up is over.
        warm_up_left = self.PROCESS_WARM_UP_SEC - (time.time() - started)
        if warm_up_left > 0:
            time.sleep(warm_up_left)
        self._flight_recorder("JFR.start name=run settings=%s maxsize=256M" % self._flight_recorder_settings())
        time.sleep(self.RECORDER_SETTLE_SEC)
        self._broker_snapshot("%s-before" % name)
        # Whole seconds of the clock of the clients, without the one that has begun and the one that ends.
        run["created_from"] = self._client_time() + 1
        time.sleep(self.MEASURE_SEC)
        run["created_until"] = self._client_time() - 1
        run["measured_sec"] = run["created_until"] - run["created_from"] + 1
        self._broker_snapshot("%s-after" % name)
        self._flight_recorder("JFR.stop name=run filename=%s/profile-%s.jfr" %
                              (KafkaService.OPERATIONAL_LOG_INFO_DIR, name))
        # Fewer than all producers: one of them had ended before the state of the brokers was saved, and the
        # time that was measured is not all under the full traffic.
        run["producers_sending_after_the_measured_time"] = self._producers_sending(producers, outputs)
        if run["producers_sending_after_the_measured_time"] < len(producers):
            self.logger.warn("Only %d of %d producers still sent when the %s producers had been measured" %
                             (run["producers_sending_after_the_measured_time"], len(producers), producer))
        self._wait_for_producers(producers, outputs, timeout_sec)
        run["sent_until"] = self._client_time()

        run.update(self.aggregate([self._producer_result(node, output)
                                   for (node, _), output in zip(producers, outputs)], self.PRODUCER_METRICS))
        # Each run is logged when it ends, so that the runs of a test that fails later are not lost.
        self.logger.info("Producer run: %s" % json.dumps(run, sort_keys=True))
        self.runs.append(run)
        return run

    def _producers_sending(self, producers, outputs):
        """How many of the producers have not ended."""
        ended = 0
        for node, of_node in self._by_node(producers, outputs):
            ended += self._int(node, "ls %s 2>/dev/null | wc -l" % " ".join("%s.exit" % output for output in of_node))
        return len(producers) - ended

    def _produce(self, partitions, producer, records_per_producer, timeout_sec, buffer_memory=None, measure=False):
        """
        Run the producers at the same time until each has sent its records or its time is over, and keep what
        they measured together with the CPU time that the brokers, the producers and the consumers used for
        their records. For a measured run the state of the brokers is saved before and after the producers, and
        the first broker is recorded with the flight recorder meanwhile.
        """
        name = "%d-%s" % (partitions, producer.replace(" ", "-"))
        timeout_sec = self._bounded(timeout_sec)
        run = {"partitions": partitions, "producers": self.NUM_PRODUCERS, "producer": producer,
               "records_requested": records_per_producer * self.NUM_PRODUCERS, "timeout_sec": timeout_sec}
        if buffer_memory is not None:
            run["producer_heap"] = self._large_buffer_heap()
        producers = self._producers()
        if measure:
            self._broker_snapshot("%s-before" % name)
            self._flight_recorder("JFR.start name=run settings=%s maxsize=256M" % self._flight_recorder_settings())
        consumer_cpu = self._consumer_cpu_seconds()
        producer_cpu = self._producer_cpu_seconds()
        run["created_from"] = self._client_time()
        broker_cpu = self._broker_cpu_seconds()
        outputs = self._start_producers(producers, name, records_per_producer, timeout_sec, buffer_memory)
        self._wait_for_producers(producers, outputs, timeout_sec)
        broker_cpu = self._broker_cpu_seconds() - broker_cpu
        run["created_until"] = self._client_time()
        producer_cpu = self._producer_cpu_seconds() - producer_cpu
        if measure:
            self._flight_recorder("JFR.stop name=run filename=%s/profile-%s.jfr" %
                                  (KafkaService.OPERATIONAL_LOG_INFO_DIR, name))
            self._broker_snapshot("%s-after" % name)

        run.update(self.aggregate([self._producer_result(node, output)
                                   for (node, _), output in zip(producers, outputs)], self.PRODUCER_METRICS))
        # Let the consumers read the last records before their CPU time is taken.
        time.sleep(3)
        consumer_cpu = self._consumer_cpu_seconds() - consumer_cpu
        if run["records"] > 0:
            million = run["records"] / 1000000.0
            run["broker_cpu_sec_per_million_records"] = round(broker_cpu / million, 1)
            run["producer_cpu_sec_per_million_records"] = round(producer_cpu / million, 1)
            run["consumer_cpu_sec_per_million_records"] = round(consumer_cpu / million, 1)
        # Each run is logged when it ends, so that the runs of a test that fails later are not lost.
        self.logger.info("Producer run: %s" % json.dumps(run, sort_keys=True))
        self.runs.append(run)
        return run

    def _large_buffer_heap(self):
        """The heap of a producer with the large buffer, chosen once from the memory of the host."""
        if self.large_buffer_heap is None:
            host_kb = self._int(self.producer_nodes[0], "awk '/^MemTotal:/ {print $2}' /proc/meminfo")
            if host_kb >= self.LARGE_BUFFER_HEAP_MIN_HOST_KB:
                self.large_buffer_heap = self.LARGE_BUFFER_HEAP
            else:
                self.large_buffer_heap = self.LARGE_BUFFER_HEAP_OF_SMALL_HOST
            self.logger.info("The host has %d kB of memory, the producers with the large buffer run with %s" %
                             (host_kb, self.large_buffer_heap))
        return self.large_buffer_heap

    def _start_producers(self, producers, name, records, timeout_sec, buffer_memory, warm_up_records=0):
        """
        Start the producers in the background of their nodes. The producers of a node are started with one
        command, so that they start together. Returns the file that each producer prints to.
        """
        started = [self._producer_command(index, name, records, timeout_sec, buffer_memory, warm_up_records)
                   for _, index in producers]
        for node, commands in self._by_node(producers, [command for _, command in started]):
            node.account.ssh(" ".join(commands), allow_fail=False)
        return [output for output, _ in started]

    def _producer_command(self, index, name, records, timeout_sec, buffer_memory, warm_up_records=0):
        """
        The file that a producer prints to, and the command that starts it in the background. The producer sends
        the records to warm up before its records, and reports on its records apart from them.
        """
        output = "%s/producer-%s-%d.out" % (ClientHosts.ROOT, name, index)
        configs = {
            "bootstrap.servers": self.kafka.bootstrap_servers(),
            "acks": "all",
            "compression.type": self.COMPRESSION_TYPE,
            "client.id": "producer-%s-%d" % (name, index),
        }
        if buffer_memory is not None:
            configs["buffer.memory"] = buffer_memory
        cmd = "%s --topic %s --num-records %d --record-size %d --throughput %d" % \
              (self._script("kafka-producer-perf-test.sh"), self.TOPIC, records + warm_up_records, self.RECORD_SIZE,
               self.RECORDS_PER_SEC // self.NUM_PRODUCERS)
        if warm_up_records > 0:
            cmd += " --warmup-records %d" % warm_up_records
        # Random keys spread the records over all partitions, as the keys of a large key space do. The tool
        # draws the same keys for the same seed, so each producer gets its own.
        cmd += " --key-distribution random --record-key-range %d --random-seed %d" % (self.KEY_RANGE, index + 1)
        cmd += " --reporting-interval 1000 --print-metrics"
        cmd += " --command-property %s" % " ".join("%s=%s" % (key, value) for key, value in sorted(configs.items()))
        # The tool does not stop before it has sent its records, and prints its totals only then.
        cmd = "timeout -k 5 %d %s" % (timeout_sec, cmd)
        if buffer_memory is not None:
            cmd = "KAFKA_HEAP_OPTS=%s %s" % (self._large_buffer_heap(), cmd)
        return output, "nohup sh -c '%s > %s 2> %s.err; echo $? > %s.exit' > /dev/null 2>&1 < /dev/null &" % \
            (cmd, output, output, output)

    def _wait_for_steady_state(self, producers, outputs, timeout_sec):
        """
        Wait until every producer reports on the records after those of its warm-up, or has ended. A producer
        that does not get there in its time is not waited for longer.
        """
        for node, of_node in self._by_node(producers, outputs):
            past = "n=0; for f in %s; do if grep -q \"%s\" $f 2>/dev/null || [ -f $f.exit ]; " \
                   "then n=$((n+1)); fi; done; [ $n -ge %d ]" % (" ".join(of_node), PRODUCER_STEADY, len(of_node))
            node.account.ssh("timeout %d sh -c 'until { %s; }; do sleep 0.5; done'" % (timeout_sec, past),
                             allow_fail=True)

    def _wait_for_producers(self, producers, outputs, timeout_sec):
        """
        Wait until the producers have ended, and stop those that are still there some time after their timeout.
        The producers of a node are waited for with one command: what the test does after the last producer has
        ended and before it saves the state of the brokers is time in which the brokers have no traffic.
        """
        for node, of_node in self._by_node(producers, outputs):
            ended = "ls %s 2>/dev/null | wc -l" % " ".join("%s.exit" % output for output in of_node)
            node.account.ssh("timeout %d sh -c 'while [ $(%s) -lt %d ]; do sleep 0.5; done'" %
                             (timeout_sec + 30, ended, len(of_node)), allow_fail=True)
            if self._int(node, ended) < len(of_node):
                self.logger.warn("A producer on %s did not end, killing the producers of the node" %
                                 node.account.hostname)
                node.account.kill_java_processes("ProducerPerformance", clean_shutdown=False, allow_fail=True)

    def _producer_result(self, node, output):
        """What a producer printed, with the number of errors that it logged and how it ended."""
        printed = self._capture(node, "cat %s 2>/dev/null; echo; echo \"#exit $(cat %s.exit 2>/dev/null)\"; "
                                      "echo \"#errors $(grep -c Exception %s.err 2>/dev/null)\"; "
                                      "echo \"#first-error $(grep -m 1 Exception %s.err 2>/dev/null)\"" %
                                (output, output, output, output), allow_fail=True)
        result = self.parse_producer_output(printed)
        if not result["finished"]:
            self.logger.warn("The producer on %s did not print its totals, it ended with %s: %s" %
                             (node.account.hostname, result.get("exit"), result.get("first_error", "")))
        return result

    @staticmethod
    def parse_producer_output(output):
        """
        What one producer measured. A producer that has sent all of its records prints its totals and its
        metrics. Of a producer that was stopped before, only the lines of its reporting intervals are there:
        they give the records that were acknowledged and their average latency, but no percentiles.
        """
        windows = []
        warm_up_windows = []
        total = None
        steady_total = None
        warm_up = False
        metrics = {}
        result = {"errors": 0}
        for line in output.splitlines():
            if line.startswith("#exit "):
                result["exit"] = line[6:].strip()
                continue
            if line.startswith("#errors "):
                result["errors"] = int(line[8:].strip() or 0)
                continue
            if line.startswith("#first-error "):
                if line[13:].strip():
                    result["first_error"] = line[13:].strip()[:300]
                continue
            if line.startswith("Warmup first "):
                warm_up = True
                continue
            if line.strip() == PRODUCER_STEADY:
                # The lines so far were about the records of the warm-up.
                warm_up_windows, windows = windows, []
                continue
            match = PRODUCER_STEADY_TOTAL.match(line)
            if match:
                steady_total = match
                continue
            window = PRODUCER_WINDOW.match(line)
            if window:
                windows.append((int(window.group(1)), float(window.group(2)), float(window.group(3)),
                                float(window.group(4))))
                continue
            match = PRODUCER_TOTAL.match(line)
            if match:
                total = match
                continue
            metric = PRODUCER_METRIC.match(line)
            if metric and metric.group(1) in ("producer-metrics", "producer-topic-metrics"):
                try:
                    value = float(metric.group(4))
                except ValueError:
                    continue
                if value == value:  # not NaN
                    metrics[(metric.group(1), metric.group(2))] = value

        if warm_up:
            # Only the records after those of the warm-up count. The totals of all records tell how many records
            # the producer got acknowledged with those of the warm-up.
            if total is not None:
                result["records_sent"] = int(total.group(1))
            else:
                result["records_sent"] = sum(window[0] for window in warm_up_windows + windows)
            if steady_total is None and not warm_up_windows:
                # The producer was stopped during its warm-up.
                windows = []
            total = steady_total
        result["finished"] = total is not None
        if total is not None:
            records = int(total.group(1))
            rate = float(total.group(2))
            result.update({
                "records": records,
                "records_per_sec": round(rate, 1),
                "seconds": round(records / rate, 1) if rate > 0 else 0.0,
                "latency_avg_ms": float(total.group(3)),
                "latency_max_ms": float(total.group(4)),
                "latency_p50_ms": int(total.group(5)),
                "latency_p95_ms": int(total.group(6)),
                "latency_p99_ms": int(total.group(7)),
                "latency_p999_ms": int(total.group(8)),
            })
        else:
            records = sum(window[0] for window in windows)
            seconds = sum(window[0] / window[1] for window in windows if window[1] > 0)
            result.update({
                "records": records,
                "records_per_sec": round(records / seconds, 1) if seconds > 0 else 0.0,
                "seconds": round(seconds, 1),
                "latency_avg_ms": round(sum(window[0] * window[2] for window in windows) / records, 2)
                if records > 0 else 0.0,
                "latency_max_ms": max([window[3] for window in windows] or [0.0]),
            })
        # The bytes are those of the compressed batches, with their headers.
        result["sent_bytes"] = metrics.get(("producer-topic-metrics", "byte-total"), 0.0)
        result["sent_records"] = metrics.get(("producer-topic-metrics", "record-send-total"), 0.0)
        result["metrics"] = dict((name, value) for (group, name), value in metrics.items()
                                 if group == "producer-metrics")
        return result

    @staticmethod
    def aggregate(producers, metric_names):
        """
        What the producers of a run measured together. The records and the records per second are sums, the
        average latency is that of all records, and a percentile is given as the lowest and the highest of the
        producers, because the percentiles of the producers cannot be combined. A metric of the producer is the
        average of the producers.
        """
        records = sum(producer["records"] for producer in producers)
        result = {
            "records": records,
            "records_per_sec": round(sum(producer["records_per_sec"] for producer in producers), 1),
            "seconds": max(producer["seconds"] for producer in producers),
            "producers_that_finished": sum(1 for producer in producers if producer["finished"]),
            "errors": sum(producer["errors"] for producer in producers),
            "latency_max_ms": max(producer["latency_max_ms"] for producer in producers),
        }
        if records > 0:
            result["latency_avg_ms"] = round(
                sum(producer["latency_avg_ms"] * producer["records"] for producer in producers) / records, 2)
        if any("records_sent" in producer for producer in producers):
            # With the records of the warm-up of each producer.
            result["records_sent"] = sum(producer.get("records_sent", producer["records"]) for producer in producers)
        for name in ("latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "latency_p999_ms"):
            values = [producer[name] for producer in producers if name in producer]
            if values:
                result[name] = {"lowest": min(values), "highest": max(values)}
        errors = sorted(set(producer["first_error"] for producer in producers if "first_error" in producer))
        if errors:
            result["first_errors"] = errors
        sent_bytes = sum(producer["sent_bytes"] for producer in producers)
        sent_records = sum(producer["sent_records"] for producer in producers)
        if sent_records > 0:
            result["bytes_per_record"] = round(sent_bytes / sent_records, 1)
        for name in metric_names:
            values = [producer["metrics"][name] for producer in producers if name in producer["metrics"]]
            if values:
                result[name] = round(sum(values) / len(values), 3)
        if "batch-size-avg" in result and "bytes_per_record" in result:
            result["records_per_batch"] = round(result["batch-size-avg"] / result["bytes_per_record"], 1)
        result["of_each_producer"] = [
            dict((name, producer[name]) for name in ("finished", "records", "records_per_sec", "latency_avg_ms",
                                                     "latency_p50_ms", "latency_p99_ms", "errors")
                 if name in producer)
            for producer in producers]
        return result

    def _producer_cpu_seconds(self):
        """The CPU time that the containers of the producers have used so far, as the sum of the producers."""
        usec = 0
        for node in self.producer_nodes:
            usec += sum(self._numbers(node, "awk '/^usage_usec/ { print $2 }' /sys/fs/cgroup/cpu.stat"))
        return usec / 1000000.0

    # ---- consumer groups

    def _consumers(self):
        """The node, the group protocol and the index in its group of each consumer."""
        return [(self.consumer_nodes[group * self.CONSUMERS_PER_GROUP + index], protocol, index)
                for group, protocol in enumerate(self.GROUP_PROTOCOLS)
                for index in range(self.CONSUMERS_PER_GROUP)]

    def _start_consumer_groups(self):
        """
        Start one consumer group for each group protocol, each consumer on its own node. A consumer prints the
        timestamp of each record instead of its value, and a recorder counts how long after their creation the
        records arrive.
        """
        recorder = "%s/latency_recorder.py" % ClientHosts.ROOT
        for node, protocol, index in self._consumers():
            node.account.create_file(recorder, LATENCY_RECORDER)
            group = "latency-%s" % protocol
            cmd = "%s --bootstrap-server %s --topic %s --group %s --from-beginning" % \
                  (self._script("kafka-console-consumer.sh"), self.kafka.bootstrap_servers(), self.TOPIC, group)
            cmd += " --command-property group.protocol=%s --command-property client.id=%s-%d" % \
                   (protocol, group, index)
            cmd += " --formatter-property print.timestamp=true --formatter-property print.value=false"
            cmd = "nohup sh -c '%s 2>> %s/consumer-%s-%d.err | python3 -u %s %s/latency-%s-%d.txt' " \
                  "> /dev/null 2>&1 < /dev/null &" % \
                  (cmd, ClientHosts.ROOT, group, index, recorder, ClientHosts.ROOT, protocol, index)
            node.account.ssh(cmd, allow_fail=False)

    def _consumer_cpu_seconds(self):
        """The CPU time that the console consumers have used so far, as the sum of the consumers."""
        ticks = 0
        for node in self.consumer_nodes:
            ticks += sum(self._numbers(node, "for pid in $(jcmd | awk '/ConsoleConsumer/ { print $1 }'); "
                                             "do awk '{ print $14 + $15 }' /proc/$pid/stat; done"))
        return ticks / 100.0

    def _wait_for_consumers(self, run):
        """
        Wait until both groups have received every record that the producers of a run got acknowledged, and add
        to the run how long after their creation its records arrived at each group. A group that stays behind
        is logged and does not fail the measurement. Of a run that was measured while its producers sent, the
        groups are waited for with all records of the run, and what is added is about the records that were
        created in the time that was measured, with how many of them there were in a second.
        """
        deadline = time.time() + self._bounded(self.CONSUME_TIMEOUT_SEC)
        sent_from = run.get("sent_from", run["created_from"])
        sent_until = run.get("sent_until", run["created_until"])
        sent = run.get("records_sent", run["records"])
        while True:
            received = self._consumed(sent_from, sent_until)
            behind = ["the %s group received %d of %d records" % (protocol, consumed["records"], sent)
                      for protocol, consumed in sorted(received.items())
                      if consumed["records"] < sent]
            if not behind or time.time() >= deadline:
                break
            time.sleep(2)
        if "sent_from" not in run:
            run["consumers"] = received
        else:
            run["consumers"] = self._consumed(run["created_from"], run["created_until"])
            for consumed in run["consumers"].values():
                consumed["records_per_sec"] = round(consumed["records"] / float(run["measured_sec"]), 1)
        if behind:
            self.logger.warn("Of the %s producers, %s" % (run["producer"], "; ".join(behind)))
        self.logger.info("Consumers of the %s producers: %s" %
                         (run["producer"], json.dumps(run["consumers"], sort_keys=True)))

    def _consumed(self, start, end):
        """
        The latency of the records that were created from start to end, for each group protocol, out of what
        the recorders of its consumers have written.
        """
        merged = dict((protocol, {}) for protocol in self.GROUP_PROTOCOLS)
        for node, protocol, index in self._consumers():
            # Adds up, for each latency, the records of the seconds of the run.
            cmd = "awk -v a=%d -v b=%d '$1 >= a && $1 <= b { c[$2] += $3 } END { for (ms in c) print ms, c[ms] }' " \
                  "%s/latency-%s-%d.txt 2>/dev/null" % (start, end, ClientHosts.ROOT, protocol, index)
            for line in self._capture(node, cmd, allow_fail=True).splitlines():
                parts = line.split()
                if len(parts) != 2:
                    continue
                try:
                    ms, records = int(parts[0]), int(parts[1])
                except ValueError:
                    continue
                merged[protocol][ms] = merged[protocol].get(ms, 0) + records
        return dict((protocol, self.latency_summary(latencies)) for protocol, latencies in merged.items())

    @staticmethod
    def latency_summary(latencies):
        """The average and the percentiles of a count of records for each latency in milliseconds."""
        total = sum(latencies.values())
        if total == 0:
            return {"records": 0}
        result = {"records": total,
                  "avg_ms": round(sum(ms * records for ms, records in latencies.items()) / float(total), 1),
                  "max_ms": max(latencies)}
        for name, fraction in (("p50_ms", 0.5), ("p95_ms", 0.95), ("p99_ms", 0.99)):
            seen = 0
            for ms in sorted(latencies):
                seen += latencies[ms]
                if seen >= fraction * total:
                    result[name] = ms
                    break
        return result


class MultiProducerPartitionCountLatencyTest(PartitionCountLatencyMeasurement):
    """
    The traffic comes from few producers that send much: four producers on four nodes, 10000 records a second
    each. From 2000 partitions on they also run with the larger buffer.
    """

    @cluster(num_nodes=12)
    @matrix(metadata_quorum=[quorum.isolated_kraft], partitions=[20, 200, 2000])
    def test_latency_with_several_producers(self, metadata_quorum, partitions):
        return self._measure(partitions)

    @cluster(num_nodes=12)
    @matrix(metadata_quorum=[quorum.isolated_kraft], partitions=[20000])
    def test_twenty_thousand_partitions_with_several_producers(self, metadata_quorum, partitions):
        return self._measure(partitions)


class ServiceInstancesPartitionCountLatencyTest(PartitionCountLatencyMeasurement):
    """
    The traffic comes from the instances of a service, each with a producer of its own that sends little: 20
    producers, five on each of four nodes, 1000 records a second each, with the same keys as the producers of
    the test above. That is half of the traffic of that test: with 40 such producers the brokers, the producers
    and the consumers together did not leave the 32 CPUs of the host of the earlier runs idle enough, and work
    waited for a CPU for 14 to 22 percent of the time. The partition counts are half of those of that test as
    well. The producers keep the default configuration and do not run a second time with a larger buffer. Each
    producer of a measured run first sends records that are not measured, so that what is measured is a producer
    that has run for a while, and the run is measured while the producers send.
    """

    NUM_PRODUCERS = 20
    PRODUCER_NODES = 4
    RECORDS_PER_SEC = 20000
    WITH_LARGE_BUFFER = False
    # An instance of a service has run for a while. A producer that has just started takes about 17 seconds of
    # CPU time to start, whatever it sends: 40 of them left the brokers on the same host without a CPU for most
    # of a run of 30 seconds.
    PROCESS_WARM_UP_SEC = 40
    # For how long the run is measured while the producers send.
    MEASURE_SEC = 60
    # The producers send for about 150 seconds when the brokers deliver the traffic. When the brokers deliver
    # less, the producers are stopped after this time, which is after the time that is measured.
    MEASURE_TIMEOUT_SEC = 240

    @cluster(num_nodes=12)
    @matrix(metadata_quorum=[quorum.isolated_kraft], partitions=[10, 100, 1000])
    def test_latency_with_service_instances(self, metadata_quorum, partitions):
        return self._measure(partitions)

    @cluster(num_nodes=12)
    @matrix(metadata_quorum=[quorum.isolated_kraft], partitions=[10000])
    def test_ten_thousand_partitions_with_service_instances(self, metadata_quorum, partitions):
        return self._measure(partitions)
