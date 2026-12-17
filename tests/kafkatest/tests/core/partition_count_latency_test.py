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

import json
import re
import time

from ducktape.mark import matrix
from ducktape.mark.resource import cluster
from ducktape.services.service import Service
from ducktape.tests.test import Test
from ducktape.utils.util import wait_until

from kafkatest.services.kafka import KafkaService, quorum
from kafkatest.version import DEV_BRANCH


class CommandLineHost(Service):
    """A node on which the test runs the command line clients."""

    ROOT = "/mnt/partition_count_latency"

    logs = {
        "command_line_output": {
            "path": ROOT,
            "collect_default": True}
    }

    def __init__(self, context):
        super(CommandLineHost, self).__init__(context, num_nodes=1)

    def start_node(self, node):
        node.version = DEV_BRANCH
        node.account.ssh("mkdir -p %s" % CommandLineHost.ROOT, allow_fail=False)

    def stop_node(self, node):
        for java_class in ("ConsoleConsumer", "ProducerPerformance"):
            node.account.kill_java_processes(java_class, clean_shutdown=False, allow_fail=True)

    def clean_node(self, node):
        self.stop_node(node)
        node.account.ssh("rm -rf %s" % CommandLineHost.ROOT, allow_fail=True)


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

# What the flight recorder of a broker records while a producer runs: where its threads execute, and where they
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

# A program that writes to the files of many partitions the way a broker appends a batch, without a broker.
INDEX_WRITE_PROBE = r"""import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.locks.LockSupport;

/**
 * Writes to the files of many partitions the way a broker appends a batch to a log segment: the batch goes to
 * the log file through its channel, then one entry goes to the memory mapped offset index and one to the memory
 * mapped time index. Each of the three writes is timed, so that the cost of the file system under a directory
 * shows without a broker. The partitions take turns, so each one is written again after partitions divided by
 * appendsPerSecond seconds.
 *
 * usage: java IndexWriteProbe.java directory partitions seconds appendsPerSecond batchBytes indexBytes
 */
public class IndexWriteProbe {

    private static final String[] WRITES = {"log write", "offset index entry", "time index entry"};
    private static final long BUCKET_NANOS = 5_000_000_000L;
    private static final long SLOW_NANOS = 1_000_000L;

    public static void main(String[] args) throws Exception {
        Path directory = Paths.get(args[0]);
        int partitions = Integer.parseInt(args[1]);
        int seconds = Integer.parseInt(args[2]);
        int appendsPerSecond = Integer.parseInt(args[3]);
        int batchBytes = Integer.parseInt(args[4]);
        // What segment.index.bytes is for a broker: the length that an index file gets when it is created.
        int indexBytes = Integer.parseInt(args[5]);

        long setupStart = System.nanoTime();
        FileChannel[] logs = new FileChannel[partitions];
        MappedByteBuffer[] offsetIndexes = new MappedByteBuffer[partitions];
        MappedByteBuffer[] timeIndexes = new MappedByteBuffer[partitions];
        for (int i = 0; i < partitions; i++) {
            Path partition = Files.createDirectories(directory.resolve("orders-" + i));
            logs[i] = FileChannel.open(partition.resolve("00000000000000000000.log"),
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
            offsetIndexes[i] = map(partition.resolve("00000000000000000000.index").toFile(), 8 * (indexBytes / 8));
            timeIndexes[i] = map(partition.resolve("00000000000000000000.timeindex").toFile(), 12 * (indexBytes / 12));
        }
        double setupMs = (System.nanoTime() - setupStart) / 1e6;

        byte[] batch = new byte[batchBytes];
        new Random(1).nextBytes(batch);
        ByteBuffer batchBuffer = ByteBuffer.wrap(batch);
        List<Integer> order = new ArrayList<>();
        for (int i = 0; i < partitions; i++)
            order.add(i);
        Collections.shuffle(order, new Random(2));

        int capacity = Math.max(1, seconds * appendsPerSecond);
        long[][] nanos = new long[WRITES.length][capacity];
        int buckets = (int) (seconds * 1_000_000_000L / BUCKET_NANOS) + 1;
        int[] bucketAppends = new int[buckets];
        long[][] bucketNanos = new long[WRITES.length][buckets];
        int[][] bucketSlow = new int[WRITES.length][buckets];
        // The counters of this thread at the start of each bucket, and at the end of the last one.
        long[][] bucketCounters = new long[buckets + 1][];

        long start = System.nanoTime();
        long end = start + seconds * 1_000_000_000L;
        long interval = 1_000_000_000L / appendsPerSecond;
        int appends = 0;
        int lastBucket = -1;
        while (appends < capacity) {
            long wait = start + appends * interval - System.nanoTime();
            if (wait > 0)
                LockSupport.parkNanos(wait);
            long t0 = System.nanoTime();
            // A probe that cannot keep up with its rate ends on time with fewer appends.
            if (t0 >= end)
                break;
            int bucket = (int) ((t0 - start) / BUCKET_NANOS);
            while (lastBucket < bucket)
                bucketCounters[++lastBucket] = threadCounters();
            int partition = order.get(appends % partitions);
            int entry = appends / partitions;

            if (batchBytes > 0) {
                batchBuffer.clear();
                while (batchBuffer.hasRemaining())
                    logs[partition].write(batchBuffer);
            }
            long t1 = System.nanoTime();
            MappedByteBuffer offsetIndex = offsetIndexes[partition];
            offsetIndex.putInt(entry * 100);
            offsetIndex.putInt(entry * batchBytes);
            long t2 = System.nanoTime();
            MappedByteBuffer timeIndex = timeIndexes[partition];
            timeIndex.putLong(System.currentTimeMillis());
            timeIndex.putInt(entry * 100);
            long t3 = System.nanoTime();

            long[] took = {t1 - t0, t2 - t1, t3 - t2};
            bucketAppends[bucket]++;
            for (int write = 0; write < WRITES.length; write++) {
                nanos[write][appends] = took[write];
                bucketNanos[write][bucket] += took[write];
                if (took[write] >= SLOW_NANOS)
                    bucketSlow[write][bucket]++;
            }
            appends++;
        }
        double elapsedSec = (System.nanoTime() - start) / 1e9;
        int usedBuckets = lastBucket + 1;
        bucketCounters[usedBuckets] = threadCounters();

        StringBuilder json = new StringBuilder("{");
        json.append("\"directory\": \"").append(directory).append("\", ");
        json.append("\"file_system\": \"").append(fileSystem(directory)).append("\", ");
        json.append("\"partitions\": ").append(partitions).append(", ");
        json.append("\"appends\": ").append(appends).append(", ");
        json.append("\"appends_per_sec\": ").append(appendsPerSecond).append(", ");
        json.append("\"batch_bytes\": ").append(batchBytes).append(", ");
        json.append("\"index_bytes\": ").append(indexBytes).append(", ");
        json.append("\"seconds\": ").append(round(elapsedSec)).append(", ");
        json.append("\"setup_ms\": ").append(round(setupMs)).append(", ");
        long[] first = bucketCounters[0];
        long[] last = bucketCounters[usedBuckets];
        if (first != null && last != null) {
            // Of the thread that wrote: its page faults, and its CPU time in user and kernel mode. The kernel
            // counts the CPU time in clock ticks of 10 ms.
            json.append("\"minor_faults\": ").append(last[0] - first[0]).append(", ");
            json.append("\"major_faults\": ").append(last[1] - first[1]).append(", ");
            json.append("\"user_cpu_ms\": ").append(10 * (last[2] - first[2])).append(", ");
            json.append("\"kernel_cpu_ms\": ").append(10 * (last[3] - first[3])).append(", ");
        }
        json.append("\"writes\": {");
        for (int write = 0; write < WRITES.length; write++) {
            long[] sorted = Arrays.copyOf(nanos[write], appends);
            Arrays.sort(sorted);
            long total = 0;
            int slow = 0;
            for (long value : sorted) {
                total += value;
                if (value >= SLOW_NANOS)
                    slow++;
            }
            json.append(write == 0 ? "\"" : ", \"").append(WRITES[write]).append("\": {");
            json.append("\"total_ms\": ").append(round(total / 1e6)).append(", ");
            json.append("\"avg_us\": ").append(round(appends == 0 ? 0 : total / 1e3 / appends)).append(", ");
            json.append("\"p50_us\": ").append(round(percentile(sorted, 0.50) / 1e3)).append(", ");
            json.append("\"p99_us\": ").append(round(percentile(sorted, 0.99) / 1e3)).append(", ");
            json.append("\"max_us\": ").append(round(percentile(sorted, 1.0) / 1e3)).append(", ");
            json.append("\"1_ms_or_longer\": ").append(slow).append("}");
        }
        // For each 5 seconds of the run: the appends, the faults and the kernel CPU time of the thread, and for
        // each kind of write its average and how many took 1 ms or longer.
        json.append("}, \"bucket_seconds\": ").append(BUCKET_NANOS / 1_000_000_000L).append(", \"buckets\": {");
        json.append("\"appends\": ").append(Arrays.toString(Arrays.copyOf(bucketAppends, usedBuckets)));
        if (first != null && last != null) {
            long[] faults = new long[usedBuckets];
            long[] kernelMs = new long[usedBuckets];
            for (int bucket = 0; bucket < usedBuckets; bucket++) {
                faults[bucket] = bucketCounters[bucket + 1][0] - bucketCounters[bucket][0];
                kernelMs[bucket] = 10 * (bucketCounters[bucket + 1][3] - bucketCounters[bucket][3]);
            }
            json.append(", \"minor_faults\": ").append(Arrays.toString(faults));
            json.append(", \"kernel_cpu_ms\": ").append(Arrays.toString(kernelMs));
        }
        for (int write = 0; write < WRITES.length; write++) {
            double[] average = new double[usedBuckets];
            for (int bucket = 0; bucket < usedBuckets; bucket++)
                average[bucket] = round(bucketAppends[bucket] == 0 ? 0 : bucketNanos[write][bucket] / 1e3 / bucketAppends[bucket]);
            json.append(", \"").append(WRITES[write]).append(" avg_us\": ").append(Arrays.toString(average));
            json.append(", \"").append(WRITES[write]).append(" 1_ms_or_longer\": ")
                .append(Arrays.toString(Arrays.copyOf(bucketSlow[write], usedBuckets)));
        }
        json.append("}}");
        System.out.println(json);
    }

    private static MappedByteBuffer map(File file, int length) throws Exception {
        // The same calls as AbstractIndex: the file gets its full length before any entry is written.
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.setLength(length);
            return raf.getChannel().map(FileChannel.MapMode.READ_WRITE, 0, length);
        }
    }

    private static String fileSystem(Path directory) {
        try {
            return Files.getFileStore(directory).type();
        } catch (Exception e) {
            return "unknown";
        }
    }

    /** Minor faults, major faults, user ticks and kernel ticks of this thread, or null where /proc has none. */
    private static long[] threadCounters() {
        try {
            String stat = new String(Files.readAllBytes(Paths.get("/proc/thread-self/stat")));
            String[] fields = stat.substring(stat.lastIndexOf(')') + 2).trim().split("\\s+");
            // After the name, the fields start at the state, which is field 3 of the file.
            return new long[] {Long.parseLong(fields[7]), Long.parseLong(fields[9]),
                Long.parseLong(fields[11]), Long.parseLong(fields[12])};
        } catch (Exception e) {
            return null;
        }
    }

    private static long percentile(long[] sorted, double fraction) {
        if (sorted.length == 0)
            return 0;
        int index = (int) Math.ceil(fraction * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, index))];
    }

    private static double round(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
"""

# A program that counts how many pages of the index files of the probe the kernel keeps in memory.
RESIDENT_PAGES = r"""import ctypes, glob, json, mmap, os, sys

# How many pages of each index file under a directory are in the page cache. The files are mapped but not read,
# so asking does not bring a page in.
libc = ctypes.CDLL(None, use_errno=True)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]

resident = []
for path in glob.glob(os.path.join(sys.argv[1], "*", "*index")):
    size = os.path.getsize(path)
    if size == 0:
        continue
    fd = os.open(path, os.O_RDONLY)
    address = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, fd, 0)
    os.close(fd)
    if address is None or address == ctypes.c_void_p(-1).value:
        continue
    pages = (size + mmap.PAGESIZE - 1) // mmap.PAGESIZE
    vector = (ctypes.c_ubyte * pages)()
    if libc.mincore(address, size, vector) == 0:
        resident.append(sum(1 for byte in vector if byte & 1))
    libc.munmap(address, size)

cached = sorted(pages for pages in resident if pages > 0)
print(json.dumps({
    "page_bytes": mmap.PAGESIZE,
    "index_files": len(resident),
    "index_files_in_page_cache": len(cached),
    "pages_in_page_cache": sum(cached),
    "pages_of_a_cached_file_p50": cached[len(cached) // 2] if cached else 0,
    "pages_of_a_cached_file_max": cached[-1] if cached else 0,
}))
"""


class PartitionCountLatencyTest(Test):
    """
    A measurement, not a test to merge: where does the latency of a topic with many partitions come from?

    The same keyed traffic is sent to a topic with 20 partitions, after it is expanded to 200 partitions, and after
    it is expanded to 2000 partitions, while a consumer group of each group protocol stays subscribed. Around
    each producer the test saves, for every broker, the request metrics, the CPU time of each thread and the
    totals of the garbage collector, and it records one broker with the flight recorder. With 200 partitions the
    producer also runs with one request in flight, with acks=1, and while no consumer is subscribed, to tell apart
    the queueing on the connection of the producer, the wait for the followers, and the work that the brokers do
    for the consumers.

    With 2000 partitions the brokers of the earlier runs spent their time in the kernel, on page faults of the
    entries that they wrote to the memory mapped indexes: a write to an index that is not in memory brought
    about 7 MB of the 10 MB of the index file into the page cache, and the page cache of the host did not hold
    the index files of 2000 partitions. To tell whether the length of the index files is the cause, the test
    ends with the same traffic to a second topic of 2000 partitions whose index files are 64 KB long, and with
    a probe that makes the writes of a broker without a broker to index files of 10 MB, 1 MB and 64 KB. The test
    also saves for every broker what its container runs on, the page faults and the CPU time in user and kernel
    mode of each thread, and the counters of its cgroup.

    The test returns what the producers, the consumers and the probe measured. The files of the brokers are
    collected with their logs and are analysed afterwards.
    """

    TOPIC = "orders"
    # A topic that gets 2000 partitions when it is created, with index files of 64 KB instead of 10 MB.
    SMALL_INDEX_TOPIC = "payments"
    SMALL_INDEX_BYTES = 64 * 1024
    BASELINE_PARTITIONS = 20
    REPLICATION_FACTOR = 3

    NUM_RECORDS = 1200000
    RECORD_SIZE = 200
    RECORDS_PER_SEC = 40000
    COMPRESSION_TYPE = "zstd"
    KEY_RANGE = 1000000
    # The default buffer.memory of 32 MB holds 2000 batches of the default batch.size, which is one batch for
    # each partition at the largest partition count of the test.
    LARGE_BUFFER_MEMORY = 512 * 1024 * 1024

    GROUP_PROTOCOLS = ["classic", "consumer"]
    CONSUMERS_PER_GROUP = 2
    # How long the brokers get to finish the leader elections, and the consumer groups to finish their rebalance,
    # after the partition count has changed.
    SETTLE_SEC = 15
    # How long the consumers get to receive the records of a producer that has ended.
    CONSUME_TIMEOUT_SEC = 90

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

    PROBE_PARTITIONS = 2000
    # How long a run of the probe may take longer than its appends, for the creation of its files.
    PROBE_SETUP_TIMEOUT_SEC = 90
    # The file system of the container, which also holds the data of the brokers.
    PROBE_DIRECTORY = "/mnt/index-write-probe"
    # The runs of the probe: name, seconds, appends per second, bytes of a batch, bytes of an index file.
    #
    # In the earlier runs with 2000 partitions a broker appended about 114 batches of 12 KB a second, 38 as the
    # leader and 76 as a follower. An entry of an index then took 5 ms on the file system of the container and
    # on a directory of the host, and 3 microseconds on a tmpfs.
    PROBES = [
        ("index-10MB", 60, 114, 12288, 10 * 1024 * 1024),
        ("index-1MB", 60, 114, 12288, 1024 * 1024),
        ("index-64KB", 60, 114, 12288, SMALL_INDEX_BYTES),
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
        super(PartitionCountLatencyTest, self).__init__(test_context=test_context)
        self.kafka = KafkaService(test_context, num_nodes=3, zk=None, controller_num_nodes_override=1,
                                  extra_kafka_opts=self.JVM_OPTIONS)
        # Debug logging would dominate the CPU time of the brokers.
        self.kafka.log_level = "INFO"
        self.client = CommandLineHost(test_context)
        self.runs = []

    def setUp(self):
        self.kafka.start()
        self.client.start()

    def teardown(self):
        # A clean shutdown takes long with this many partitions and adds nothing to the test.
        self.client.stop()
        for node in self.kafka.nodes:
            self.kafka.stop_node(node, clean_shutdown=False, timeout_sec=60)
        self.kafka.stop()

    @cluster(num_nodes=5)
    @matrix(metadata_quorum=[quorum.isolated_kraft])
    def test_latency_at_each_partition_count(self, metadata_quorum):
        self.kafka.create_topic({
            "topic": self.TOPIC,
            "partitions": self.BASELINE_PARTITIONS,
            "replication-factor": self.REPLICATION_FACTOR,
            "configs": {"min.insync.replicas": 2}
        })
        for node in self.kafka.nodes:
            node.account.create_file(self._flight_recorder_settings(), FLIGHT_RECORDER_SETTINGS)
        self._save_environment()
        self._start_consumer_groups()
        # The first records are handled by code that the JVMs of the brokers have not compiled yet.
        self._produce("warm-up", self.BASELINE_PARTITIONS, "default", observe=False)
        self._wait_for_consumers()

        time.sleep(self.SETTLE_SEC)
        self._produce("baseline", 20, "default", profile=True)

        self._add_partitions(200)
        time.sleep(self.SETTLE_SEC)
        # The first producer that writes to new partitions is slow for some seconds.
        self._produce("scaled-out", 200, "first write", num_records=self.NUM_RECORDS // 6, observe=False)
        self._produce("scaled-out", 200, "default", profile=True)
        # The broker handles the requests of one connection one after the other. With a single request in flight
        # no request of the producer waits behind another one, so its latency is what the broker takes for it.
        self._produce("scaled-out", 200, "one in flight",
                      properties={"max.in.flight.requests.per.connection": 1})
        # The leader answers without waiting for the followers.
        self._produce("scaled-out", 200, "acks 1", properties={"acks": 1})
        # Without the fetch requests of consumers that wait for records of the partitions.
        self._wait_for_consumers()
        self._stop_consumers()
        self._produce("scaled-out", 200, "no consumers", profile=True)
        self._start_consumer_groups()
        self._wait_for_consumers()

        self._add_partitions(2000)
        time.sleep(self.SETTLE_SEC)
        self._produce("scaled-out", 2000, "first write", num_records=self.NUM_RECORDS // 6,
                      buffer_memory=self.LARGE_BUFFER_MEMORY, observe=False)
        self._produce("scaled-out", 2000, "large buffer", buffer_memory=self.LARGE_BUFFER_MEMORY, profile=True)
        self._wait_for_consumers()

        # The same traffic to as many partitions whose index files are short. The first topic is deleted before,
        # so that the brokers have 2000 partitions again.
        self._stop_consumers()
        self._delete_topic()
        self._create_small_index_topic(2000)
        self._start_consumer_groups(self.SMALL_INDEX_TOPIC)
        time.sleep(self.SETTLE_SEC)
        self._produce("small-index", 2000, "first write", topic=self.SMALL_INDEX_TOPIC,
                      num_records=self.NUM_RECORDS // 6, buffer_memory=self.LARGE_BUFFER_MEMORY, observe=False)
        self._produce("small-index", 2000, "large buffer", topic=self.SMALL_INDEX_TOPIC,
                      buffer_memory=self.LARGE_BUFFER_MEMORY, profile=True)
        self._wait_for_consumers()

        results = {"runs": self.runs, "index_write_probe": self._probe_index_writes()}
        self.logger.info("Results:\n%s" % json.dumps(results, indent=2, sort_keys=True))
        return results

    # ---- topic

    def _script(self, name):
        return self.kafka.path.script(name, self.kafka.nodes[0])

    def _run(self, cmd):
        node = self.client.nodes[0]
        self.logger.debug("Running %s" % cmd)
        return "".join(node.account.ssh_capture(cmd, allow_fail=False))

    def _topics(self, arguments):
        return self._run("%s --bootstrap-server %s %s" %
                         (self._script("kafka-topics.sh"), self.kafka.bootstrap_servers(), arguments))

    def _partition_count(self):
        description = self._topics("--describe --topic %s" % self.TOPIC)
        total = re.search(r"PartitionCount:\s*(\d+)", description)
        if total is None:
            raise Exception("Cannot read the partition count of %s from: %s" % (self.TOPIC, description[:500]))
        return int(total.group(1))

    def _add_partitions(self, partitions):
        self._topics("--alter --topic %s --partitions %d" % (self.TOPIC, partitions))
        wait_until(lambda: self._partition_count() == partitions, timeout_sec=120, backoff_sec=2,
                   err_msg="%s did not reach %d partitions" % (self.TOPIC, partitions))
        for node in self.kafka.nodes:
            wait_until(lambda: self._topic_directories(node) == partitions, timeout_sec=300, backoff_sec=2,
                       err_msg="Broker %s did not create the directories of the added partitions of %s" %
                               (node.account.hostname, self.TOPIC))

    def _delete_topic(self):
        """Delete the first topic and wait until no broker has a partition of it left."""
        self._topics("--delete --topic %s" % self.TOPIC)
        for node in self.kafka.nodes:
            # A broker renames the directory of a deleted partition at once and removes it a minute later.
            wait_until(lambda: self._int(node, "find %s-* -maxdepth 1 -type d -name '%s-*' ! -name '*-delete' "
                                               "2>/dev/null | wc -l" %
                                         (KafkaService.DATA_LOG_DIR_PREFIX, self.TOPIC)) == 0,
                       timeout_sec=300, backoff_sec=2,
                       err_msg="Broker %s did not delete the partitions of %s" % (node.account.hostname, self.TOPIC))

    def _create_small_index_topic(self, partitions):
        self._topics("--create --topic %s --partitions %d --replication-factor %d "
                     "--config min.insync.replicas=2 --config segment.index.bytes=%d" %
                     (self.SMALL_INDEX_TOPIC, partitions, self.REPLICATION_FACTOR, self.SMALL_INDEX_BYTES))
        for node in self.kafka.nodes:
            wait_until(lambda: self._topic_directories(node, self.SMALL_INDEX_TOPIC) == partitions,
                       timeout_sec=300, backoff_sec=2,
                       err_msg="Broker %s did not create the directories of the partitions of %s" %
                               (node.account.hostname, self.SMALL_INDEX_TOPIC))

    # ---- brokers

    def _int(self, node, cmd):
        """The number that a command prints last, or 0 if it prints none."""
        output = "".join(node.account.ssh_capture(cmd, allow_fail=True)).split()
        try:
            return int(output[-1])
        except (IndexError, ValueError):
            self.logger.warn("No number in the output of %s: %s" % (cmd, " ".join(output)[-500:]))
            return 0

    def _topic_directories(self, node, topic=None):
        return self._int(node, "find %s-* -maxdepth 1 -type d -name '%s-*' 2>/dev/null | wc -l" %
                         (KafkaService.DATA_LOG_DIR_PREFIX, topic or self.TOPIC))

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
        each thread and the counters of the container. The files are collected with the logs of the brokers.
        """
        for node in self.kafka.nodes:
            pid = self.kafka.pids(node)[0]
            prefix = "%s/diag-%s" % (KafkaService.OPERATIONAL_LOG_INFO_DIR, label)
            cmd = "date +%%s.%%N > %s.time; " % prefix
            # One line for each thread, which starts with the id that jstack prints as nid.
            cmd += "cat /proc/%s/task/*/stat > %s.taskstat 2>/dev/null; " % (pid, prefix)
            cmd += "for f in %s /proc/%s/io; do echo \"#file $f\"; cat $f; done > %s.system 2>&1; " % \
                   (" ".join(self.SYSTEM_FILES), pid, prefix)
            cmd += "jstack %s | grep '^\"' > %s.threads 2>&1; jstat -gc %s > %s.gc 2>&1; " % (pid, prefix, pid, prefix)
            cmd += "%s org.apache.kafka.tools.JmxTool --jmx-url service:jmx:rmi:///jndi/rmi://127.0.0.1:%d/jmxrmi " \
                   "--one-time true --report-format properties --attributes Count,Mean,Value %s > %s.jmx 2>&1" % \
                   (self._script("kafka-run-class.sh"), self.kafka.jmx_port,
                    " ".join("--object-name '%s'" % name for name in self.JMX_OBJECT_NAMES), prefix)
            node.account.ssh(cmd, allow_fail=True)

    def _save_environment(self):
        """
        Saves for each broker what its container runs on: the kernel, the file system that holds its data, the
        limits of its cgroup and the settings of the kernel for dirty pages. The file is collected with its logs.
        """
        for node in self.kafka.nodes:
            data = KafkaService.DATA_LOG_DIR_1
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
                ("broker", "tr '\\0' ' ' < /proc/%s/cmdline; echo; java -version" % self.kafka.pids(node)[0]),
            ]
            script = "; ".join("echo '# %s'; %s" % (title, command) for title, command in commands)
            node.account.ssh("{ %s; } > %s/environment.txt 2>&1" % (script, KafkaService.OPERATIONAL_LOG_INFO_DIR),
                             allow_fail=True)
            file_system = "".join(node.account.ssh_capture("df -T %s | tail -1" % data, allow_fail=True)).strip()
            self.logger.info("The data of %s is on: %s" % (node.account.hostname, file_system))

    def _probe_index_writes(self):
        """
        On the first broker, while the brokers are idle, append to the files of as many partitions as the topic
        has at the end, the way a broker appends a batch, once for each run of the probe. Returns what the
        writes took in each run and how many pages of the index files were in the page cache when it ended. The
        counters of the container and of the host are saved before and after each run. A probe that fails is
        logged and does not fail the measurement.
        """
        node = self.kafka.nodes[0]
        source = "%s/IndexWriteProbe.java" % KafkaService.OPERATIONAL_LOG_INFO_DIR
        resident = "%s/resident_pages.py" % KafkaService.OPERATIONAL_LOG_INFO_DIR
        directory = self.PROBE_DIRECTORY
        results = {}
        try:
            node.account.create_file(source, INDEX_WRITE_PROBE)
            node.account.create_file(resident, RESIDENT_PAGES)
            for name, seconds, appends_per_sec, batch_bytes, index_bytes in self.PROBES:
                output = "%s/index-write-probe-%s.json" % (KafkaService.OPERATIONAL_LOG_INFO_DIR, name)
                counters = "for f in %s; do echo \"#file $f\"; cat $f; done" % " ".join(self.SYSTEM_FILES)
                cmd = "rm -rf %s; mkdir -p %s && %s > %s.before.system 2>&1; " % (directory, directory, counters, output)
                cmd += "timeout %d java -Xmx256m %s %s %d %d %d %d %d > %s 2> %s.err; " % \
                       (seconds + self.PROBE_SETUP_TIMEOUT_SEC, source, directory, self.PROBE_PARTITIONS, seconds,
                        appends_per_sec, batch_bytes, index_bytes, output, output)
                cmd += "%s > %s.after.system 2>&1; timeout 120 python3 %s %s > %s.resident 2>&1; " % \
                       (counters, output, resident, directory, output)
                cmd += "rm -rf %s; cat %s" % (directory, output)
                printed = "".join(node.account.ssh_capture(cmd, allow_fail=True)).strip()
                try:
                    results[name] = json.loads(printed)
                except ValueError:
                    error = "".join(node.account.ssh_capture("tail -c 1000 %s.err" % output, allow_fail=True))
                    results[name] = {"directory": directory, "error": (printed + " " + error).strip()[-1000:]}
                page_cache = "".join(node.account.ssh_capture("cat %s.resident" % output, allow_fail=True)).strip()
                try:
                    results[name]["page_cache"] = json.loads(page_cache)
                except ValueError:
                    results[name]["page_cache"] = {"error": page_cache[-500:]}
                self.logger.info("Index write probe, %s: %s" % (name, json.dumps(results[name], sort_keys=True)))
        except Exception as e:
            self.logger.warn("The index write probe failed: %s" % e)
        return results

    def _flight_recorder_settings(self):
        return "%s/request-handling.jfc" % KafkaService.OPERATIONAL_LOG_INFO_DIR

    def _flight_recorder(self, command):
        """Run a flight recorder command on the first broker. Its output is saved with the logs of the broker."""
        node = self.kafka.nodes[0]
        node.account.ssh("jcmd %s %s >> %s/flight-recorder.out 2>&1" %
                         (self.kafka.pids(node)[0], command, KafkaService.OPERATIONAL_LOG_INFO_DIR), allow_fail=True)

    # ---- producer

    def _produce(self, stage, partitions, producer, buffer_memory=None, num_records=None, properties=None,
                 observe=True, profile=False, topic=None):
        """
        Run a producer until it has sent its records, and keep what it measured together with the CPU time that
        the brokers and the consumers used for its records. With observe, the state of the brokers is saved before
        and after the producer, and with profile the first broker is recorded with the flight recorder meanwhile.
        """
        num_records = num_records or self.NUM_RECORDS
        name = "%s-%d-%s" % (stage, partitions, producer.replace(" ", "-"))
        output = "%s/producer-%s.out" % (CommandLineHost.ROOT, name)
        configs = {
            "bootstrap.servers": self.kafka.bootstrap_servers(),
            "acks": "all",
            "compression.type": self.COMPRESSION_TYPE,
            "client.id": "producer-%s" % name,
        }
        if buffer_memory is not None:
            configs["buffer.memory"] = buffer_memory
        configs.update(properties or {})
        cmd = "%s --topic %s --num-records %d --record-size %d --throughput %d" % \
              (self._script("kafka-producer-perf-test.sh"), topic or self.TOPIC, num_records, self.RECORD_SIZE,
               self.RECORDS_PER_SEC)
        # Random keys spread the records over all partitions, as the keys of a large key space do.
        cmd += " --key-distribution random --record-key-range %d --print-metrics" % self.KEY_RANGE
        cmd += " --command-property %s" % " ".join("%s=%s" % (key, value) for key, value in sorted(configs.items()))
        if buffer_memory is not None:
            # The default heap of the tool is smaller than the buffer.
            cmd = "KAFKA_HEAP_OPTS=-Xmx2G " + cmd
        cmd += " > %s 2> %s.err" % (output, output)

        run = {"stage": stage, "partitions": partitions, "producer": producer}
        if observe:
            self._broker_snapshot("%s-before" % name)
        if profile:
            self._flight_recorder("JFR.start name=run settings=%s maxsize=256M" % self._flight_recorder_settings())
        consumer_cpu = self._consumer_cpu_seconds()
        run["created_from"] = self._client_time()
        broker_cpu = self._broker_cpu_seconds()
        self._run(cmd)
        broker_cpu = self._broker_cpu_seconds() - broker_cpu
        run["created_until"] = self._client_time()
        if profile:
            self._flight_recorder("JFR.stop name=run filename=%s/profile-%s.jfr" %
                                  (KafkaService.OPERATIONAL_LOG_INFO_DIR, name))
        if observe:
            self._broker_snapshot("%s-after" % name)
        run.update(self._parse_producer_output(self._run("cat %s" % output)))
        run["broker_cpu_sec_per_million_records"] = round(broker_cpu * 1000000.0 / run["records"], 1)
        # Let the consumers read the last records before their CPU time is taken.
        time.sleep(3)
        run["consumer_cpu_sec_per_million_records"] = round(
            (self._consumer_cpu_seconds() - consumer_cpu) * 1000000.0 / run["records"], 1)
        # Each run is logged when it ends, so that the runs of a test that fails later are not lost.
        self.logger.info("Producer run: %s" % json.dumps(run, sort_keys=True))
        self.runs.append(run)

    def _client_time(self):
        """
        The time in seconds on the node of the clients. The producers stamp the records and the consumers time
        their arrival with the clock of that node.
        """
        return int(self._run("date +%s").strip())

    def _parse_producer_output(self, output):
        summary = None
        metrics = {}
        for line in output.splitlines():
            total = re.search(r"(\d+)\D*? records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), "
                              r"([\d.]+) ms avg latency, ([\d.]+) ms max latency, "
                              r"(\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99.9th", line)
            if total:
                summary = total
                continue
            metric = re.match(r"^(\S+?):(\S+?):\{(.*?)\}\s+:\s+(\S+)\s*$", line)
            if metric and metric.group(1) in ("producer-metrics", "producer-topic-metrics"):
                try:
                    value = float(metric.group(4))
                except ValueError:
                    continue
                if value == value:  # not NaN
                    metrics[(metric.group(1), metric.group(2))] = value
        if summary is None:
            raise Exception("The producer did not print its totals: %s" % output[-2000:])
        sent_bytes = metrics.get(("producer-topic-metrics", "byte-total"))
        sent_records = metrics.get(("producer-topic-metrics", "record-send-total"))
        if not sent_bytes or not sent_records:
            raise Exception("The producer did not print the bytes and records that it sent: %s" % output[-2000:])

        records = int(summary.group(1))
        result = {
            "records": records,
            "records_per_sec": round(float(summary.group(2)), 1),
            "seconds": round(records / float(summary.group(2)), 1),
            "latency_avg_ms": float(summary.group(4)),
            "latency_p50_ms": int(summary.group(6)),
            "latency_p95_ms": int(summary.group(7)),
            "latency_p99_ms": int(summary.group(8)),
            "latency_p999_ms": int(summary.group(9)),
            # The bytes are those of the compressed batches, with their headers.
            "bytes_per_record": round(sent_bytes / sent_records, 1),
        }
        for name in self.PRODUCER_METRICS:
            if ("producer-metrics", name) in metrics:
                result[name] = round(metrics[("producer-metrics", name)], 3)
        if "batch-size-avg" in result:
            result["records_per_batch"] = round(result["batch-size-avg"] / result["bytes_per_record"], 1)
        return result

    # ---- consumer groups

    def _start_consumer_groups(self, topic=None):
        """
        Start one consumer group for each group protocol. Each consumer prints the timestamp of each record
        instead of its value, and a recorder counts how long after their creation the records arrive.
        """
        topic = topic or self.TOPIC
        node = self.client.nodes[0]
        recorder = "%s/latency_recorder.py" % CommandLineHost.ROOT
        node.account.create_file(recorder, LATENCY_RECORDER)
        for protocol in self.GROUP_PROTOCOLS:
            group = "scale-in-%s" % protocol
            for index in range(self.CONSUMERS_PER_GROUP):
                # A consumer that is assigned a partition without a committed offset reads it from the beginning,
                # so that it misses no record of a partition that was added after it started.
                cmd = "%s --bootstrap-server %s --topic %s --group %s --from-beginning" % \
                      (self._script("kafka-console-consumer.sh"), self.kafka.bootstrap_servers(), topic, group)
                # A short metadata age lets the classic group notice a change of the partition count quickly.
                cmd += " --command-property group.protocol=%s --command-property metadata.max.age.ms=5000" % protocol
                cmd += " --command-property client.id=%s-%d" % (group, index)
                cmd += " --formatter-property print.timestamp=true --formatter-property print.value=false"
                cmd = "nohup sh -c '%s 2>> %s/consumer-%s-%d.err | python3 -u %s %s/latency-%s-%d.txt' " \
                      "> /dev/null 2>&1 < /dev/null &" % \
                      (cmd, CommandLineHost.ROOT, group, index, recorder, CommandLineHost.ROOT, protocol, index)
                node.account.ssh(cmd, allow_fail=False)

    def _stop_consumers(self):
        """Stop the consumers so that they leave their groups, and wait until their processes have ended."""
        node = self.client.nodes[0]
        node.account.kill_java_processes("ConsoleConsumer", clean_shutdown=True, allow_fail=True)
        try:
            wait_until(lambda: self._int(node, "jcmd | grep -c ConsoleConsumer") == 0, timeout_sec=60, backoff_sec=2,
                       err_msg="The consumers did not stop")
        except Exception as e:
            self.logger.warn("%s, killing them" % e)
            node.account.kill_java_processes("ConsoleConsumer", clean_shutdown=False, allow_fail=True)

    def _wait_for_consumers(self):
        """
        Wait until both groups have received every record of every producer that has run, and add to each run
        how long after their creation its records arrived at each group. A group that stays behind is logged and
        does not fail the measurement.
        """
        deadline = time.time() + self.CONSUME_TIMEOUT_SEC
        while True:
            recorded = self._recorded_latency()
            behind = []
            for run in self.runs:
                run["consumers"] = {}
                for protocol in self.GROUP_PROTOCOLS:
                    consumed = self._latency_between(recorded.get(protocol, {}), run["created_from"],
                                                     run["created_until"])
                    run["consumers"][protocol] = consumed
                    if consumed["records"] < run["records"]:
                        behind.append("the %s group received %d of the %d records that the %s producer sent to the "
                                      "%d partitions" % (protocol, consumed["records"], run["records"],
                                                         run["producer"], run["partitions"]))
            if not behind or time.time() >= deadline:
                break
            time.sleep(2)
        if behind:
            self.logger.warn("After %d seconds, %s" % (self.CONSUME_TIMEOUT_SEC, "; ".join(behind)))

    def _consumer_cpu_seconds(self):
        """The CPU time that the console consumers have used so far, as the sum of the consumers."""
        node = self.client.nodes[0]
        ticks = 0
        for pid in node.account.ssh_capture("jcmd | awk '/ConsoleConsumer/ { print $1 }'", allow_fail=True):
            if pid.strip().isdigit():
                ticks += self._int(node, "awk '{print $14 + $15}' /proc/%s/stat" % pid.strip())
        return ticks / 100.0

    def _recorded_latency(self):
        """What the latency recorders have written: group protocol -> second of creation -> milliseconds -> records."""
        output = self._run("for f in %s/latency-*.txt; do echo \"#file $f\"; cat $f 2>/dev/null; done" %
                           CommandLineHost.ROOT)
        recorded = {}
        seconds = None
        for line in output.splitlines():
            if line.startswith("#file "):
                protocol = re.search(r"latency-([a-z]+)-\d+\.txt", line)
                seconds = recorded.setdefault(protocol.group(1), {}) if protocol else None
                continue
            parts = line.split()
            if seconds is None or len(parts) != 3:
                continue
            try:
                second, ms, records = int(parts[0]), int(parts[1]), int(parts[2])
            except ValueError:
                continue
            latencies = seconds.setdefault(second, {})
            latencies[ms] = latencies.get(ms, 0) + records
        return recorded

    @staticmethod
    def _latency_between(seconds, start, end):
        """The latency of the records that were created from start to end, out of what one group has recorded."""
        merged = {}
        for second in range(int(start), int(end) + 1):
            for ms, records in seconds.get(second, {}).items():
                merged[ms] = merged.get(ms, 0) + records
        total = sum(merged.values())
        if total == 0:
            return {"records": 0}
        result = {"records": total,
                  "avg_ms": round(sum(ms * records for ms, records in merged.items()) / float(total), 1),
                  "max_ms": max(merged)}
        for name, fraction in (("p50_ms", 0.5), ("p95_ms", 0.95), ("p99_ms", 0.99)):
            seen = 0
            for ms in sorted(merged):
                seen += merged[ms]
                if seen >= fraction * total:
                    result[name] = ms
                    break
        return result
