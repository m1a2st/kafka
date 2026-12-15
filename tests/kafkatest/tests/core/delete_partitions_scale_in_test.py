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

    ROOT = "/mnt/delete_partitions_scale_in"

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
        for java_class in ("ConsoleConsumer", "VerifiableConsumer", "ProducerPerformance"):
            node.account.kill_java_processes(java_class, clean_shutdown=False, allow_fail=True)

    def clean_node(self, node):
        self.stop_node(node)
        node.account.ssh("rm -rf %s" % CommandLineHost.ROOT, allow_fail=True)


class RebalanceTimeout(Exception):
    pass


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


class DeletePartitionsScaleInTest(Test):
    """
    Scales a topic out and back in while its traffic stays the same, and measures at each partition count what
    the partitions cost:

    - what a broker holds for the topic while it is idle: memory maps of index files, open files and live heap
    - how a keyed producer batches the same records, and how much broker CPU time the records take. The producer
      runs once with its default configuration and once with a buffer that is large enough for every partition,
      so that the limit of the default buffer is told apart from what the partitions cost on the brokers
    - how many offset commit records idle consumer groups write, and how much CPU time the brokers use meanwhile
    - how long a consumer group takes to rebalance when a member joins it and when that member leaves it

    The partitions that were added are then deleted. The test checks that the deletion completes while consumer
    groups are subscribed and that the brokers release what they held for the deleted partitions, and it runs
    the same measurements once more.
    """

    TOPIC = "orders"
    BASELINE_PARTITIONS = 20
    SCALED_OUT_PARTITIONS = [200, 2000]
    REPLICATION_FACTOR = 3
    # The first metadata version that supports the deletion of partitions. It is not a production version yet.
    METADATA_VERSION = "4.5-IV2"
    WRITE_GRACE_MS = 5000
    DRAIN_TIMEOUT_MS = 10000

    NUM_RECORDS = 1200000
    RECORD_SIZE = 200
    RECORDS_PER_SEC = 40000
    COMPRESSION_TYPE = "zstd"
    KEY_RANGE = 1000000
    # The default buffer.memory of 32 MB holds 2000 batches of the default batch.size, which is one batch for
    # each partition at the largest partition count of the test.
    LARGE_BUFFER_MEMORY = 512 * 1024 * 1024

    CONSUMERS_PER_GROUP = 2
    COMMIT_WINDOW_SEC = 20
    MAX_COMMIT_WINDOWS = 6

    REBALANCE_MEMBERS = 3
    # A group counts as rebalanced once its members own every partition and have printed nothing for this long.
    REBALANCE_QUIET_SEC = 3
    REBALANCE_TIMEOUT_SEC = 120

    # The tuning that test_tuning_at_each_partition_count tries. The first value of each list is the default.
    TUNED_LINGER_MS = [5, 50, 500]
    TUNED_REPLICA_FETCHERS = [1, 4]

    # What test_producer_startup_at_the_largest_partition_count saves about a producer that it observes.
    OBSERVE_AT_SEC = [3, 7, 12]
    # The test method has to end before the test runner gives up on it after 30 minutes.
    TEST_BUDGET_MINUTES = 27
    JMX_OBJECT_NAMES = [
        "kafka.network:type=RequestMetrics,name=*,request=Produce",
        "kafka.network:type=RequestMetrics,name=*,request=FetchFollower",
        "kafka.network:type=RequestMetrics,name=*,request=FetchConsumer",
        "kafka.network:type=RequestChannel,name=*",
        "kafka.network:type=SocketServer,name=*",
        "kafka.server:type=KafkaRequestHandlerPool,name=*",
        "kafka.server:type=DelayedOperationPurgatory,name=*,delayedOperation=*",
        "kafka.server:type=ReplicaManager,name=*",
    ]

    PRODUCER_METRICS = [
        "batch-size-avg",
        "records-per-request-avg",
        "compression-rate-avg",
        "request-rate",
        "request-size-avg",
        "record-queue-time-avg",
        "request-latency-avg",
        "bufferpool-wait-ratio",
    ]

    def __init__(self, test_context):
        super(DeletePartitionsScaleInTest, self).__init__(test_context=test_context)
        self.kafka = KafkaService(
            test_context, num_nodes=3, zk=None, controller_num_nodes_override=1,
            server_prop_overrides=[
                ["unstable.feature.versions.enable", "true"],
                # Let the controller advance a deletion every second, and let the brokers delete the files of a
                # removed partition without the usual delay.
                ["partition.drain.check.interval.ms", "1000"],
                ["log.segment.delete.delay.ms", "1000"],
            ])
        # Debug logging would dominate the CPU time of the brokers.
        self.kafka.log_level = "INFO"
        self.client = CommandLineHost(test_context)
        # group id -> group protocol
        self.groups = {}

    def setUp(self):
        self.kafka.start()
        self.kafka.upgrade_metadata_version(self.METADATA_VERSION)
        self.client.start()

    def teardown(self):
        # A clean shutdown takes long with this many partitions and adds nothing to the test.
        self.client.stop()
        for node in self.kafka.nodes:
            self.kafka.stop_node(node, clean_shutdown=False, timeout_sec=60)
        self.kafka.stop()

    @cluster(num_nodes=5)
    @matrix(metadata_quorum=[quorum.isolated_kraft])
    def test_scale_out_then_scale_in(self, metadata_quorum):
        self.kafka.create_topic({
            "topic": self.TOPIC,
            "partitions": self.BASELINE_PARTITIONS,
            "replication-factor": self.REPLICATION_FACTOR,
            "configs": {
                "min.insync.replicas": 2,
                "partition.drain.write.grace.ms": self.WRITE_GRACE_MS,
                "partition.drain.timeout.ms": self.DRAIN_TIMEOUT_MS,
            }
        })
        self._start_consumer_groups()
        # The first records are handled by code that the JVMs of the brokers have not compiled yet.
        self._produce("warm-up")

        stages = [self._measure("baseline", self.BASELINE_PARTITIONS)]
        for partitions in self.SCALED_OUT_PARTITIONS:
            self._topics("--alter --topic %s --partitions %d" % (self.TOPIC, partitions))
            self._wait_for_partition_count(partitions, timeout_sec=120)
            stages.append(self._measure("scaled-out", partitions))

        deletion = self._delete_partitions(self.BASELINE_PARTITIONS)
        stages.append(self._measure("scaled-in", self.BASELINE_PARTITIONS))

        results = {"stages": stages, "deletion": deletion}
        self.logger.info("Results:\n%s" % json.dumps(results, indent=2, sort_keys=True))
        self.logger.info("Summary:\n%s" % self._summary(stages, deletion))

        baseline, widest, scaled_in = stages[0], stages[-2], stages[-1]
        assert scaled_in["producer"]["records"] == self.NUM_RECORDS, \
            "The producer sent %s of %d records after the partitions were deleted" % \
            (scaled_in["producer"]["records"], self.NUM_RECORDS)
        # The index files of the deleted partitions must not stay mapped. The slack covers the segments that
        # the kept partitions and the internal topics may have rolled in the meantime.
        allowed = baseline["broker"]["index_mmaps"] * 1.2 + 20
        assert scaled_in["broker"]["index_mmaps"] <= allowed, \
            "A broker maps %.0f index files after the deletion, compared with %.0f before the topic was scaled out " \
            "and %.0f at %d partitions" % (scaled_in["broker"]["index_mmaps"], baseline["broker"]["index_mmaps"],
                                           widest["broker"]["index_mmaps"], widest["partitions"])
        return results

    @cluster(num_nodes=5)
    @matrix(metadata_quorum=[quorum.isolated_kraft])
    def test_tuning_at_each_partition_count(self, metadata_quorum):
        """
        Sends the same traffic at each partition count with every combination of a longer linger time of the
        producer and more replica fetcher threads of the brokers, to tell how much of the cost of the partitions
        such tuning takes away. The producer has the large buffer in every run, and the consumer groups of the
        other test read the records meanwhile.
        """
        self.kafka.create_topic({
            "topic": self.TOPIC,
            "partitions": self.BASELINE_PARTITIONS,
            "replication-factor": self.REPLICATION_FACTOR,
            "configs": {"min.insync.replicas": 2}
        })
        self._start_consumer_groups()
        self._produce("warm-up")

        stages = []
        for partitions in [self.BASELINE_PARTITIONS] + self.SCALED_OUT_PARTITIONS:
            if partitions != self.BASELINE_PARTITIONS:
                self._topics("--alter --topic %s --partitions %d" % (self.TOPIC, partitions))
                self._wait_for_partition_count(partitions, timeout_sec=120)
            for node in self.kafka.nodes:
                wait_until(lambda: self._topic_directories(node) == partitions, timeout_sec=300, backoff_sec=2,
                           err_msg="Broker %s did not create the directories of the %d partitions of %s" %
                                   (node.account.hostname, partitions, self.TOPIC))
            # Let the brokers finish the leader elections and the consumer groups their rebalance.
            time.sleep(15)

            runs = []
            fetchers = self.TUNED_REPLICA_FETCHERS[0]
            for target in self.TUNED_REPLICA_FETCHERS:
                threads = self._set_replica_fetchers(fetchers, target)
                fetchers = target
                for linger_ms in self.TUNED_LINGER_MS:
                    run = self._produce("tuning-%d-fetchers-%d-linger-%d" % (partitions, fetchers, linger_ms),
                                        buffer_memory=self.LARGE_BUFFER_MEMORY, properties={"linger.ms": linger_ms})
                    run["replica_fetchers"] = fetchers
                    run["replica_fetcher_threads"] = threads
                    run["linger_ms"] = linger_ms
                    # Each run is logged when it ends, so that the runs of a test that fails later are not lost.
                    self.logger.info("Tuning run with %d partitions: %s" % (partitions, json.dumps(run, sort_keys=True)))
                    runs.append(run)
            self._set_replica_fetchers(fetchers, self.TUNED_REPLICA_FETCHERS[0])
            stages.append({"partitions": partitions, "runs": runs})

        results = {"stages": stages}
        self.logger.info("Results:\n%s" % json.dumps(results, indent=2, sort_keys=True))
        return results

    @cluster(num_nodes=5)
    @matrix(metadata_quorum=[quorum.isolated_kraft])
    def test_producer_startup_at_the_largest_partition_count(self, metadata_quorum):
        """
        Looks into why the producer with the large buffer keeps up with its rate at the largest partition count
        in test_scale_out_then_scale_in, and falls behind from its first seconds on in
        test_tuning_at_each_partition_count. The test repeats what test_scale_out_then_scale_in does up to that
        run, without the idle cost and the rebalances, and then runs the same producer again after each of the
        things that differ between the two tests. It asserts nothing: it returns the runs, and saves thread dumps
        and metrics of the producer and of the brokers with the logs.
        """
        started = time.time()
        self.kafka.create_topic({
            "topic": self.TOPIC,
            "partitions": self.BASELINE_PARTITIONS,
            "replication-factor": self.REPLICATION_FACTOR,
            "configs": {
                "min.insync.replicas": 2,
                "partition.drain.write.grace.ms": self.WRITE_GRACE_MS,
                "partition.drain.timeout.ms": self.DRAIN_TIMEOUT_MS,
            }
        })
        self._start_consumer_groups()
        self._produce("warm-up")

        steps = []

        def record(step, run):
            run["step"] = step
            run["minutes_into_test"] = round((time.time() - started) / 60.0, 1)
            # Each run is logged when it ends, so that the runs of a test that fails later are not lost.
            self.logger.info("Startup run %s: %s" % (step, json.dumps(run, sort_keys=True)))
            steps.append(run)

        def minutes_left():
            return self.TEST_BUDGET_MINUTES - (time.time() - started) / 60.0

        counts = [self.BASELINE_PARTITIONS] + self.SCALED_OUT_PARTITIONS
        for partitions in counts:
            if partitions != self.BASELINE_PARTITIONS:
                self._topics("--alter --topic %s --partitions %d" % (self.TOPIC, partitions))
                self._wait_for_partition_count(partitions, timeout_sec=120)
            time.sleep(15)
            self._broker_footprint()
            self._index_mmaps_by_topic(self.kafka.nodes[0])
            record("%d partitions, default buffer" % partitions, self._produce("startup-%d-default" % partitions))
            record("%d partitions, large buffer after default buffer" % partitions,
                   self._produce("startup-%d-large" % partitions, buffer_memory=self.LARGE_BUFFER_MEMORY))

        partitions = counts[-1]
        record("large buffer after large buffer",
               self._produce("startup-%d-large-again" % partitions, buffer_memory=self.LARGE_BUFFER_MEMORY))
        record("large buffer, observed",
               self._produce_observed("startup-%d-large-observed" % partitions, buffer_memory=self.LARGE_BUFFER_MEMORY))
        if minutes_left() >= 3.5:
            time.sleep(60)
            record("large buffer after 60 idle seconds",
                   self._produce_observed("startup-%d-large-after-idle" % partitions,
                                          buffer_memory=self.LARGE_BUFFER_MEMORY))
        if minutes_left() >= 3.5:
            self._set_replica_fetchers(1, 2)
            self._set_replica_fetchers(2, 1)
            record("large buffer after the replica fetchers were changed and changed back",
                   self._produce_observed("startup-%d-large-after-fetchers" % partitions,
                                          buffer_memory=self.LARGE_BUFFER_MEMORY))
        if minutes_left() >= 5:
            record("default buffer, a quarter of the records, observed",
                   self._produce_observed("startup-%d-default-observed" % partitions,
                                          num_records=self.NUM_RECORDS // 4))
            record("large buffer after default buffer, observed",
                   self._produce_observed("startup-%d-large-after-default" % partitions,
                                          buffer_memory=self.LARGE_BUFFER_MEMORY))

        results = {"steps": steps}
        self.logger.info("Results:\n%s" % json.dumps(results, indent=2, sort_keys=True))
        return results

    @cluster(num_nodes=5)
    @matrix(metadata_quorum=[quorum.isolated_kraft])
    def test_latency_of_producer_and_consumers(self, metadata_quorum):
        """
        Scales the topic out and back in as test_scale_out_then_scale_in does, and measures at each partition
        count the latency on both sides: how long the producer waits for the acknowledgement of a record, and how
        long after its creation a record arrives at the consumers of each group protocol. It also measures the
        CPU time of the consumers. The producer runs with its default configuration and with the large buffer.

        The first producer that writes to new partitions is slow for some seconds, so after each expansion a
        short run writes to the new partitions before the runs that are measured.
        """
        self.kafka.create_topic({
            "topic": self.TOPIC,
            "partitions": self.BASELINE_PARTITIONS,
            "replication-factor": self.REPLICATION_FACTOR,
            "configs": {
                "min.insync.replicas": 2,
                "partition.drain.write.grace.ms": self.WRITE_GRACE_MS,
                "partition.drain.timeout.ms": self.DRAIN_TIMEOUT_MS,
            }
        })
        self._start_consumer_groups(record_latency=True)
        self._produce("warm-up")

        runs = []

        def produce(stage, partitions, producer, **arguments):
            run = {"stage": stage, "partitions": partitions, "producer": producer}
            consumer_cpu = self._consumer_cpu_seconds()
            run["created_from"] = time.time()
            run.update(self._produce("latency-%s-%d-%s" % (stage, partitions, producer.replace(" ", "-")), **arguments))
            run["created_until"] = time.time()
            # Let the consumers read the last records before their CPU time is taken.
            time.sleep(3)
            run["consumer_cpu_sec_per_million_records"] = round(
                (self._consumer_cpu_seconds() - consumer_cpu) * 1000000.0 / run["records"], 1)
            self.logger.info("Latency run: %s" % json.dumps(run, sort_keys=True))
            runs.append(run)

        def stage(name, partitions, new_partitions):
            # Let the brokers finish the leader elections and the consumer groups their rebalance.
            time.sleep(15)
            self._broker_footprint()
            if new_partitions:
                produce(name, partitions, "first write", num_records=self.NUM_RECORDS // 6)
            produce(name, partitions, "default")
            produce(name, partitions, "large buffer", buffer_memory=self.LARGE_BUFFER_MEMORY)

        stage("baseline", self.BASELINE_PARTITIONS, False)
        for partitions in self.SCALED_OUT_PARTITIONS:
            self._topics("--alter --topic %s --partitions %d" % (self.TOPIC, partitions))
            self._wait_for_partition_count(partitions, timeout_sec=120)
            for node in self.kafka.nodes:
                wait_until(lambda: self._topic_directories(node) == partitions, timeout_sec=300, backoff_sec=2,
                           err_msg="Broker %s did not create the directories of the %d partitions of %s" %
                                   (node.account.hostname, partitions, self.TOPIC))
            stage("scaled-out", partitions, True)
        deletion = self._delete_partitions(self.BASELINE_PARTITIONS)
        stage("scaled-in", self.BASELINE_PARTITIONS, False)

        # The recorders write every second.
        time.sleep(5)
        recorded = self._recorded_latency()
        for run in runs:
            run["consumers"] = dict(
                (protocol, self._latency_between(seconds, run["created_from"], run["created_until"]))
                for protocol, seconds in recorded.items())
        results = {"runs": runs, "deletion": deletion}
        self.logger.info("Results:\n%s" % json.dumps(results, indent=2, sort_keys=True))
        return results

    # ---- stages

    def _measure(self, name, partitions):
        self.logger.info("Measuring stage %s with %d partitions" % (name, partitions))
        # Let the brokers finish the leader elections and the consumer groups their rebalance.
        time.sleep(15)
        stage = {"stage": name, "partitions": partitions}
        stage["broker"] = self._broker_footprint()
        stage["index_mmaps_by_topic"] = self._index_mmaps_by_topic(self.kafka.nodes[0])
        stage["producer"] = self._produce("%s-%d" % (name, partitions))
        stage["producer_large_buffer"] = self._produce("%s-%d-large-buffer" % (name, partitions),
                                                       buffer_memory=self.LARGE_BUFFER_MEMORY)
        stage["idle"] = self._idle_cost()
        stage["rebalance"] = self._rebalance_times(name, partitions)
        self.logger.info("Stage %s with %d partitions: %s" % (name, partitions, json.dumps(stage, sort_keys=True)))
        return stage

    def _delete_partitions(self, partitions):
        started = time.time()
        self._topics("--alter --topic %s --decrease-partitions-to %d" % (self.TOPIC, partitions))
        self._wait_for_partition_count(partitions, timeout_sec=600)
        removed = time.time()
        for node in self.kafka.nodes:
            wait_until(lambda: self._topic_directories(node) == partitions, timeout_sec=300, backoff_sec=2,
                       err_msg="Broker %s did not delete the directories of the removed partitions of %s" %
                               (node.account.hostname, self.TOPIC))
        return {
            "seconds_until_removed": round(removed - started, 1),
            "seconds_until_files_deleted": round(time.time() - started, 1),
            "write_grace_ms": self.WRITE_GRACE_MS,
            "drain_timeout_ms": self.DRAIN_TIMEOUT_MS,
        }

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

    def _partition_counts(self):
        """The partitions that the topic has, and how many of them are being deleted."""
        description = self._topics("--describe --topic %s" % self.TOPIC)
        total = re.search(r"PartitionCount:\s*(\d+)", description)
        draining = re.search(r"DrainingPartitionCount:\s*(\d+)", description)
        if total is None:
            raise Exception("Cannot read the partition count of %s from: %s" % (self.TOPIC, description[:500]))
        return int(total.group(1)), int(draining.group(1)) if draining else 0

    def _wait_for_partition_count(self, partitions, timeout_sec):
        wait_until(lambda: self._partition_counts() == (partitions, 0), timeout_sec=timeout_sec, backoff_sec=2,
                   err_msg="%s did not reach %d partitions with none of them being deleted" % (self.TOPIC, partitions))

    # ---- brokers

    def _int(self, node, cmd):
        """The number that a command prints last, or 0 if it prints none."""
        output = "".join(node.account.ssh_capture(cmd, allow_fail=True)).split()
        try:
            return int(output[-1])
        except (IndexError, ValueError):
            self.logger.warn("No number in the output of %s: %s" % (cmd, " ".join(output)[-500:]))
            return 0

    def _topic_directories(self, node):
        return self._int(node, "find %s-* -maxdepth 1 -type d -name '%s-*' 2>/dev/null | wc -l" %
                         (KafkaService.DATA_LOG_DIR_PREFIX, self.TOPIC))

    def _broker_footprint(self):
        """What the broker processes hold, as the average of the brokers."""
        samples = []
        for node in self.kafka.nodes:
            pid = self.kafka.pids(node)[0]
            sample = {
                "index_mmaps": self._int(node, "grep -cE '/[0-9]{20}\\.(index|timeindex)' /proc/%s/maps" % pid),
                "mmaps": self._int(node, "wc -l < /proc/%s/maps" % pid),
                "open_files": self._int(node, "ls /proc/%s/fd | wc -l" % pid),
                "topic_directories": self._topic_directories(node),
            }
            # The histogram of live objects runs a full collection, so its total is the live heap.
            live_bytes = self._int(node, "jmap -histo:live %s | tail -n 1" % pid)
            if live_bytes > 0:
                sample["live_heap_mb"] = live_bytes / (1024.0 * 1024.0)
            samples.append(sample)
        return dict((key, round(sum(sample[key] for sample in samples) / float(len(samples)), 1))
                    for key in samples[0] if all(key in sample for sample in samples))

    def _index_mmaps_by_topic(self, node):
        """The index files that a broker maps for each topic. The files of deleted logs are listed apart."""
        pid = self.kafka.pids(node)[0]
        counts = {}
        cmd = "grep -E '/[0-9]{20}\\.(index|timeindex)' /proc/%s/maps" % pid
        for line in node.account.ssh_capture(cmd, allow_fail=True):
            mapped = re.search(r"/([^/]+)/\d{20}\.(?:index|timeindex)( \(deleted\))?\s*$", line)
            if mapped is None:
                continue
            topic = re.sub(r"-\d+(\.[0-9a-f]+-(delete|stray))?$", "", mapped.group(1))
            if mapped.group(2) or mapped.group(1).endswith("-delete"):
                topic += " (deleted)"
            counts[topic] = counts.get(topic, 0) + 1
        return counts

    def _broker_cpu_seconds(self):
        """The CPU time that the broker processes have used so far, as the sum of the brokers."""
        ticks = 0
        for node in self.kafka.nodes:
            pid = self.kafka.pids(node)[0]
            ticks += self._int(node, "awk '{print $14 + $15}' /proc/%s/stat" % pid)
        return ticks / 100.0

    def _replica_fetcher_threads(self, node):
        return self._int(node, "jstack %s | grep -c '^\"ReplicaFetcherThread-'" % self.kafka.pids(node)[0])

    def _set_replica_fetchers(self, current, target):
        """
        Change num.replica.fetchers of all brokers from the current value to the target while the brokers run.
        A broker accepts at most twice and at least half of the value that it has, so the value is changed in
        steps. Returns the replica fetcher threads that a broker runs afterwards, as the average of the brokers.
        """
        # A broker fetches from each of the other brokers with as many threads as have partitions to fetch.
        leaders = self.kafka.num_nodes - 1
        while current != target:
            current = min(target, current * 2) if target > current else max(target, (current + 1) // 2)
            self._run("%s --bootstrap-server %s --entity-type brokers --entity-default --alter "
                      "--add-config num.replica.fetchers=%d" %
                      (self._script("kafka-configs.sh"), self.kafka.bootstrap_servers(), current))
            wait_until(lambda: all(leaders * (current // 2) < self._replica_fetcher_threads(node) <= leaders * current
                                   for node in self.kafka.nodes),
                       timeout_sec=90, backoff_sec=2,
                       err_msg="The brokers did not change to %d replica fetchers for each leader" % current)
            wait_until(lambda: re.search(r"\bPartition: \d+", self._topics("--describe --under-replicated-partitions")) is None,
                       timeout_sec=120, backoff_sec=2,
                       err_msg="Partitions stayed under-replicated after the change to %d replica fetchers" % current)
        # Let the fetchers that were restarted catch up before the next run.
        time.sleep(5)
        threads = [self._replica_fetcher_threads(node) for node in self.kafka.nodes]
        return round(sum(threads) / float(len(threads)), 1)

    # ---- producer

    def _producer_command(self, name, buffer_memory=None, properties=None, num_records=None):
        cmd = "%s --topic %s --num-records %d --record-size %d --throughput %d" % \
              (self._script("kafka-producer-perf-test.sh"), self.TOPIC, num_records or self.NUM_RECORDS,
               self.RECORD_SIZE, self.RECORDS_PER_SEC)
        # Random keys spread the records over all partitions, as the keys of a large key space do.
        cmd += " --key-distribution random --record-key-range %d --print-metrics" % self.KEY_RANGE
        cmd += " --command-property bootstrap.servers=%s acks=all compression.type=%s client.id=producer-%s" % \
               (self.kafka.bootstrap_servers(), self.COMPRESSION_TYPE, name)
        if buffer_memory is not None:
            cmd += " buffer.memory=%d" % buffer_memory
        for key, value in sorted((properties or {}).items()):
            cmd += " %s=%s" % (key, value)
        return cmd

    def _produce(self, name, buffer_memory=None, properties=None, num_records=None):
        output = "%s/producer-%s.out" % (CommandLineHost.ROOT, name)
        cmd = self._producer_command(name, buffer_memory, properties, num_records)
        if buffer_memory is not None:
            cmd = "KAFKA_HEAP_OPTS=-Xmx2G " + cmd
        cmd += " > %s 2> %s.err" % (output, output)

        cpu_before = self._broker_cpu_seconds()
        self._run(cmd)
        cpu_seconds = self._broker_cpu_seconds() - cpu_before
        return self._parse_producer_output(self._run("cat %s" % output), cpu_seconds)

    def _produce_observed(self, name, buffer_memory=None, properties=None, num_records=None):
        """
        Runs the producer as _produce does, and saves what the producer and the brokers do meanwhile: thread
        dumps and the memory of the producer and thread dumps of the first broker a few seconds after the
        producer has started, the garbage collection log of the producer, and a snapshot of the brokers before
        and after the run. The files are collected with the logs, and nothing in them is checked.
        """
        node = self.client.nodes[0]
        broker = self.kafka.nodes[0]
        output = "%s/producer-%s.out" % (CommandLineHost.ROOT, name)
        environment = "KAFKA_OPTS=-Xlog:gc:file=%s.gc.log" % output
        if buffer_memory is not None:
            environment += " KAFKA_HEAP_OPTS=-Xmx2G"
        cmd = "%s nohup %s > %s 2> %s.err < /dev/null & echo $!" % \
              (environment, self._producer_command(name, buffer_memory, properties, num_records), output, output)

        self._broker_snapshot("%s-before" % name)
        cpu_before = self._broker_cpu_seconds()
        pid = int("".join(node.account.ssh_capture(cmd, allow_fail=False)).split()[-1])
        started = time.time()
        for seconds in self.OBSERVE_AT_SEC:
            time.sleep(max(0, started + seconds - time.time()))
            prefix = "%s/producer-%s-at-%ds" % (CommandLineHost.ROOT, name, seconds)
            node.account.ssh(
                "jstack %d > %s.stacks 2>&1; (grep -E 'VmRSS|VmSize|Threads' /proc/%d/status; "
                "for f in memory.current memory.max memory.events memory.pressure; do echo $f; "
                "cat /sys/fs/cgroup/$f; done) > %s.memory 2>&1" % (pid, prefix, pid, prefix), allow_fail=True)
            broker.account.ssh("jstack %s > %s/diag-%s-at-%ds.stacks 2>&1" %
                               (self.kafka.pids(broker)[0], KafkaService.OPERATIONAL_LOG_INFO_DIR, name, seconds),
                               allow_fail=True)
        wait_until(lambda: self._int(node, "kill -0 %d 2> /dev/null; echo $?" % pid) != 0,
                   timeout_sec=600, backoff_sec=2, err_msg="The producer %s did not end" % name)
        cpu_seconds = self._broker_cpu_seconds() - cpu_before
        self._broker_snapshot("%s-after" % name)
        return self._parse_producer_output(self._run("cat %s" % output), cpu_seconds)

    def _broker_snapshot(self, label):
        """
        Saves for each broker the CPU time that each of its threads has used, the totals of its garbage collector
        and its request metrics. The files are collected with the logs of the brokers, and nothing in them is
        checked.
        """
        for node in self.kafka.nodes:
            pid = self.kafka.pids(node)[0]
            prefix = "%s/diag-%s" % (KafkaService.OPERATIONAL_LOG_INFO_DIR, label)
            cmd = "date +%%s.%%N > %s.time; jstack %s | grep '^\"' > %s.threads 2>&1; jstat -gc %s > %s.gc 2>&1; " % \
                  (prefix, pid, prefix, pid, prefix)
            cmd += "%s org.apache.kafka.tools.JmxTool --jmx-url service:jmx:rmi:///jndi/rmi://127.0.0.1:%d/jmxrmi " \
                   "--one-time true --report-format properties --attributes Count,Mean,Value %s > %s.jmx 2>&1" % \
                   (self._script("kafka-run-class.sh"), self.kafka.jmx_port,
                    " ".join("--object-name '%s'" % name for name in self.JMX_OBJECT_NAMES), prefix)
            node.account.ssh(cmd, allow_fail=True)

    def _parse_producer_output(self, output, broker_cpu_seconds):
        summary = None
        metrics = {}
        windows = []
        for line in output.splitlines():
            total = re.search(r"(\d+)\D*? records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), "
                              r"([\d.]+) ms avg latency, ([\d.]+) ms max latency, "
                              r"(\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99.9th", line)
            if total:
                summary = total
                continue
            # The producer prints its progress every five seconds: records, records per second, average latency.
            window = re.search(r"^(\d+) records sent, ([\d.]+) records/sec .*?, ([\d.]+) ms avg latency", line)
            if window:
                windows.append([int(window.group(1)), float(window.group(2)), float(window.group(3))])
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
            "broker_cpu_sec_per_million_records": round(broker_cpu_seconds * 1000000.0 / records, 1),
            "first_windows": windows[:6],
        }
        for name in self.PRODUCER_METRICS:
            if ("producer-metrics", name) in metrics:
                result[name] = round(metrics[("producer-metrics", name)], 3)
        sent_bytes = metrics.get(("producer-topic-metrics", "byte-total"))
        sent_records = metrics.get(("producer-topic-metrics", "record-send-total"))
        if sent_bytes and sent_records:
            result["bytes_per_record"] = round(sent_bytes / sent_records, 1)
        return result

    # ---- consumer groups

    def _start_consumer_groups(self, record_latency=False):
        """
        Start one consumer group for each group protocol. The groups get IDs that the group coordinator stores
        in different partitions of the offsets topic, so that the records of each group can be counted.

        With record_latency, each consumer prints the timestamp of each record instead of its value, and a
        recorder counts how long after their creation the records arrive.
        """
        offsets_partitions = self.kafka.num_nodes  # offsets.topic.num.partitions of the system tests
        taken = set()
        for protocol in ("classic", "consumer"):
            suffix = 0
            while True:
                group = "scale-in-%s-%d" % (protocol, suffix)
                if self._offsets_partition(group, offsets_partitions) not in taken:
                    break
                suffix += 1
            taken.add(self._offsets_partition(group, offsets_partitions))
            self.groups[group] = protocol

        node = self.client.nodes[0]
        recorder = "%s/latency_recorder.py" % CommandLineHost.ROOT
        if record_latency:
            node.account.create_file(recorder, LATENCY_RECORDER)
        for group, protocol in self.groups.items():
            for index in range(self.CONSUMERS_PER_GROUP):
                # A short metadata age lets the classic group notice a change of the partition count quickly.
                cmd = "%s --bootstrap-server %s --topic %s --group %s" % \
                      (self._script("kafka-console-consumer.sh"), self.kafka.bootstrap_servers(), self.TOPIC, group)
                cmd += " --command-property group.protocol=%s --command-property metadata.max.age.ms=5000" % protocol
                cmd += " --command-property client.id=%s-%d" % (group, index)
                errors = "%s/consumer-%s-%d.err" % (CommandLineHost.ROOT, group, index)
                if record_latency:
                    cmd += " --formatter-property print.timestamp=true --formatter-property print.value=false"
                    cmd = "nohup sh -c '%s 2>> %s | python3 -u %s %s/latency-%s-%d.txt' > /dev/null 2>&1 < /dev/null &" % \
                          (cmd, errors, recorder, CommandLineHost.ROOT, protocol, index)
                else:
                    cmd = "nohup %s > /dev/null 2>> %s < /dev/null &" % (cmd, errors)
                node.account.ssh(cmd, allow_fail=False)
        wait_until(lambda: len(self._offsets_log_end()) == offsets_partitions, timeout_sec=120, backoff_sec=2,
                   err_msg="The offsets topic was not created")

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

    @staticmethod
    def _offsets_partition(group, offsets_partitions):
        """The partition of the offsets topic that holds a group: abs(groupId.hashCode()) % partitions."""
        hash_code = 0
        for character in group:
            hash_code = (31 * hash_code + ord(character)) & 0xFFFFFFFF
        if hash_code & 0x80000000:
            hash_code -= 1 << 32
        if hash_code == -(1 << 31):
            return 0
        return abs(hash_code) % offsets_partitions

    def _offsets_log_end(self):
        """The log end offset of each partition of the offsets topic."""
        output = self._run("%s --bootstrap-server %s --topic __consumer_offsets 2>/dev/null || true" %
                           (self._script("kafka-get-offsets.sh"), self.kafka.bootstrap_servers()))
        offsets = {}
        for line in output.splitlines():
            parts = line.strip().split(":")
            if len(parts) == 3 and parts[0] == "__consumer_offsets" and parts[2].isdigit():
                offsets[int(parts[1])] = int(parts[2])
        return offsets

    def _idle_cost(self):
        """
        What the cluster does while nothing is produced or consumed: the records that each group appends to the
        offsets topic every second, and the CPU time that the brokers use every second. A window is repeated
        until two windows in a row agree, so that the records of a rebalance are not counted.
        """
        offsets_partitions = self.kafka.num_nodes
        previous_rates = None
        rates = {}
        cpu_cores = 0.0
        start_offsets, start_cpu, start = self._offsets_log_end(), self._broker_cpu_seconds(), time.time()
        for _ in range(self.MAX_COMMIT_WINDOWS):
            time.sleep(self.COMMIT_WINDOW_SEC)
            end_offsets, end_cpu, end = self._offsets_log_end(), self._broker_cpu_seconds(), time.time()
            cpu_cores = round((end_cpu - start_cpu) / (end - start), 2)
            rates = {}
            for group, protocol in self.groups.items():
                partition = self._offsets_partition(group, offsets_partitions)
                appended = end_offsets.get(partition, 0) - start_offsets.get(partition, 0)
                rates[protocol] = round(appended / (end - start), 1)
            if previous_rates is not None and all(
                    abs(rates[protocol] - previous_rates[protocol]) <= max(0.3 * max(rates[protocol], previous_rates[protocol]), 2.0)
                    for protocol in rates):
                break
            previous_rates = rates
            start_offsets, start_cpu, start = end_offsets, end_cpu, end
        return {"offset_commit_records_per_sec": rates, "broker_cpu_cores": cpu_cores}

    # ---- rebalance

    def _rebalance_times(self, name, partitions):
        """
        How long a group that reads nothing takes to rebalance when a member joins it and when that member leaves
        it again, for each group protocol. The consumers print an event with a timestamp whenever partitions
        are revoked from them or assigned to them, and the times are taken from those events.
        """
        result = {}
        for protocol in ("classic", "consumer"):
            group = "rebalance-%s-%s-%d" % (protocol, name, partitions)
            members = []
            try:
                for index in range(self.REBALANCE_MEMBERS):
                    members.append(self._start_member(group, protocol, index))
                self._wait_until_rebalanced(members, partitions, self.REBALANCE_MEMBERS)

                joiner = self._start_member(group, protocol, self.REBALANCE_MEMBERS)
                members.append(joiner)
                events = self._wait_until_rebalanced(members, partitions, self.REBALANCE_MEMBERS + 1)
                join = self._rebalance_time(events, joiner, "startup_complete")

                self._signal_member(joiner, "TERM")
                events = self._wait_until_rebalanced(members, partitions, self.REBALANCE_MEMBERS)
                leave = self._rebalance_time(events, joiner, "shutdown_requested")
                result[protocol] = {"join": join, "leave": leave}
            except RebalanceTimeout as e:
                self.logger.warn("Group %s: %s" % (group, e))
                result[protocol] = {"error": str(e)}
            finally:
                for member in members:
                    self._signal_member(member, "TERM")
        return result

    def _start_member(self, group, protocol, index):
        node = self.client.nodes[0]
        events = "%s/%s-%d.events" % (CommandLineHost.ROOT, group, index)
        # The group reads from the end of the topic, so that it consumes nothing while it is measured.
        cmd = "nohup %s --bootstrap-server %s --topic %s --group-id %s --group-protocol %s --reset-policy latest" % \
              (self._script("kafka-verifiable-consumer.sh"), self.kafka.bootstrap_servers(), self.TOPIC, group,
               protocol)
        cmd += " > %s 2> %s.err < /dev/null & echo $!" % (events, events)
        pid = "".join(node.account.ssh_capture(cmd, allow_fail=False)).split()[-1]
        return {"events": events, "pid": int(pid)}

    def _signal_member(self, member, signal_name):
        self.client.nodes[0].account.ssh("kill -%s %d" % (signal_name, member["pid"]), allow_fail=True)

    def _member_events(self, members):
        """The events that each member has printed so far, by the file that the member writes them to."""
        files = " ".join(member["events"] for member in members)
        output = self._run("for f in %s; do echo \"#file $f\"; cat $f 2>/dev/null; done" % files)
        events = {}
        current = None
        for line in output.splitlines():
            if line.startswith("#file "):
                current = line[len("#file "):].strip()
                events[current] = []
            elif current is not None and line.startswith("{"):
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if "name" in event and "timestamp" in event:
                    events[current].append(event)
        return events

    @staticmethod
    def _event_partitions(event):
        return set(partition["partition"] for partition in event.get("partitions") or [])

    @staticmethod
    def _owned_partitions(events):
        """The partitions that a member owns after the events that it has printed."""
        owned = set()
        for event in events:
            if event["name"] == "partitions_assigned":
                owned |= DeletePartitionsScaleInTest._event_partitions(event)
            elif event["name"] == "partitions_revoked":
                owned -= DeletePartitionsScaleInTest._event_partitions(event)
            elif event["name"] == "shutdown_complete":
                owned = set()
        return owned

    def _wait_until_rebalanced(self, members, partitions, live_members):
        """
        Wait until the given number of members are running, they own every partition exactly once and in equal
        shares, and none of them has printed an event for a while. Returns the events of the members.

        The shares have to be equal because a member that starts first owns every partition before the others
        have joined: at that point each partition has an owner, but the group is still going to move them.
        """
        deadline = time.time() + self.REBALANCE_TIMEOUT_SEC
        state = "no events"
        while time.time() < deadline:
            events = self._member_events(members)
            names = dict((path, set(event["name"] for event in printed)) for path, printed in events.items())
            live = [path for path in events
                    if "startup_complete" in names[path] and "shutdown_complete" not in names[path]]
            owned = [self._owned_partitions(events[path]) for path in live]
            timestamps = [event["timestamp"] for printed in events.values() for event in printed]
            state = "%d members are running and own %s partitions" % (len(live), [len(o) for o in owned])
            if len(live) == live_members and sum(len(o) for o in owned) == partitions and \
                    len(set().union(*owned)) == partitions and \
                    max(len(o) for o in owned) - min(len(o) for o in owned) <= 1 and \
                    time.time() * 1000 - max(timestamps) >= self.REBALANCE_QUIET_SEC * 1000:
                return events
            time.sleep(1)
        raise RebalanceTimeout("%d members did not own the %d partitions within %d seconds: %s" %
                               (live_members, partitions, self.REBALANCE_TIMEOUT_SEC, state))

    def _rebalance_time(self, events, member, trigger):
        """
        The times of the rebalance that the given event of the given member started: how long the group took
        until the last partition was assigned, and for how long partitions were revoked and not yet assigned.
        """
        started = max(event["timestamp"] for event in events[member["events"]] if event["name"] == trigger)
        later = [event for printed in events.values() for event in printed
                 if event["timestamp"] >= started and self._event_partitions(event)]
        assigned = [event["timestamp"] for event in later if event["name"] == "partitions_assigned"]
        revoked = [event["timestamp"] for event in later if event["name"] == "partitions_revoked"]
        return {
            "seconds_until_assigned": round((max(assigned) - started) / 1000.0, 2) if assigned else None,
            "seconds_unassigned": round((max(assigned) - min(revoked)) / 1000.0, 2) if assigned and revoked else None,
            "partitions_revoked": sum(len(self._event_partitions(event)) for event in later
                                      if event["name"] == "partitions_revoked"),
        }

    # ---- report

    def _summary(self, stages, deletion):
        columns = [
            ("stage", lambda stage: stage["stage"]),
            ("partitions", lambda stage: stage["partitions"]),
            ("index mmaps", lambda stage: stage["broker"].get("index_mmaps")),
            ("open files", lambda stage: stage["broker"].get("open_files")),
            ("live heap MB", lambda stage: stage["broker"].get("live_heap_mb")),
            ("batch bytes", lambda stage: stage["producer"].get("batch-size-avg")),
            ("bytes/record", lambda stage: stage["producer"].get("bytes_per_record")),
            ("records/s", lambda stage: stage["producer"].get("records_per_sec")),
            ("records/s large buffer", lambda stage: stage["producer_large_buffer"].get("records_per_sec")),
            ("request ms large buffer", lambda stage: stage["producer_large_buffer"].get("request-latency-avg")),
            ("p99 ms large buffer", lambda stage: stage["producer_large_buffer"].get("latency_p99_ms")),
            ("broker CPU s/M records large buffer",
             lambda stage: stage["producer_large_buffer"].get("broker_cpu_sec_per_million_records")),
            ("idle broker cores", lambda stage: stage["idle"].get("broker_cpu_cores")),
            ("idle commits/s classic", lambda stage: stage["idle"]["offset_commit_records_per_sec"].get("classic")),
            ("idle commits/s consumer", lambda stage: stage["idle"]["offset_commit_records_per_sec"].get("consumer")),
            ("join s unassigned classic",
             lambda stage: stage["rebalance"]["classic"].get("join", {}).get("seconds_unassigned")),
            ("join s unassigned consumer",
             lambda stage: stage["rebalance"]["consumer"].get("join", {}).get("seconds_unassigned")),
            ("leave s unassigned classic",
             lambda stage: stage["rebalance"]["classic"].get("leave", {}).get("seconds_unassigned")),
            ("leave s unassigned consumer",
             lambda stage: stage["rebalance"]["consumer"].get("leave", {}).get("seconds_unassigned")),
        ]
        lines = [" | ".join(name for name, _ in columns)]
        for stage in stages:
            lines.append(" | ".join(str(value(stage)) for _, value in columns))
        lines.append("deletion: %s" % json.dumps(deletion, sort_keys=True))
        return "\n".join(lines)
