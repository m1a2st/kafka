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


class DeletePartitionsScaleInTest(Test):
    """
    Sends the same keyed traffic to a topic with its original partition count, after each of two expansions, and
    after the added partitions are deleted again. A consumer group of each group protocol stays subscribed to the
    topic throughout.

    The test checks that

    - the deletion completes while the consumer groups are subscribed, and the brokers delete the directories of
      the removed partitions and no longer map their index files
    - every producer delivers all of its records, at each partition count and after the deletion
    - both consumer groups receive every record of every producer
    - after the deletion the producer sends as few bytes for each record as before the expansion, which it does
      only when its batches are as full as before

    The test also returns what the same traffic costs at each partition count: the size of the batches, the bytes
    sent for each record, the CPU time of the brokers and of the consumers, the latency of the producer, and the
    latency from the creation of a record to its arrival at a consumer. These values depend on the machines that
    run the test, so they are reported and not checked.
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
    # each partition at the largest partition count of the test. A second producer with a buffer that is large
    # enough for every partition tells the limit of the default buffer apart from what the partitions cost.
    LARGE_BUFFER_MEMORY = 512 * 1024 * 1024
    # By how much the bytes that the producer sends for each record may be higher after the deletion than before
    # the expansion. With ten times the partitions the producer of this test sends over a quarter more.
    MAX_BYTES_PER_RECORD_INCREASE = 0.1

    GROUP_PROTOCOLS = ["classic", "consumer"]
    CONSUMERS_PER_GROUP = 2
    # How long the brokers get to finish the leader elections, and the consumer groups to finish their rebalance,
    # after the partition count has changed.
    SETTLE_SEC = 15
    # How long the consumers get to receive the records of a producer that has ended.
    CONSUME_TIMEOUT_SEC = 60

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
        # What the brokers hold at each partition count, and what each producer and its consumers measured.
        self.stages = []
        self.runs = []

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
        # The first records are handled by code that the JVMs of the brokers have not compiled yet. Waiting for
        # them also shows that the consumers of both groups work before the stages are measured.
        self._produce("warm-up", self.BASELINE_PARTITIONS, "default")
        self._wait_for_consumers()

        self._measure("baseline", self.BASELINE_PARTITIONS)
        for partitions in self.SCALED_OUT_PARTITIONS:
            self._add_partitions(partitions)
            self._measure("scaled-out", partitions, new_partitions=True)
        deletion = self._delete_partitions(self.BASELINE_PARTITIONS)
        self._measure("scaled-in", self.BASELINE_PARTITIONS)
        self._wait_for_consumers()

        results = {"stages": self.stages, "runs": self.runs, "deletion": deletion}
        self.logger.info("Results:\n%s" % json.dumps(results, indent=2, sort_keys=True))

        # The index files of the deleted partitions must not stay mapped. The slack covers the segments that
        # the kept partitions and the internal topics may have rolled in the meantime.
        baseline, widest, scaled_in = self.stages[0], self.stages[-2], self.stages[-1]
        assert baseline["broker"]["index_mmaps"] > 0, "Cannot count the index files that the brokers map"
        assert scaled_in["broker"]["index_mmaps"] <= baseline["broker"]["index_mmaps"] * 1.2 + 20, \
            "A broker maps %.0f index files after the deletion, compared with %.0f before the topic was scaled out " \
            "and %.0f with %d partitions" % (scaled_in["broker"]["index_mmaps"], baseline["broker"]["index_mmaps"],
                                             widest["broker"]["index_mmaps"], widest["partitions"])

        # With the added partitions the producer sends smaller batches, which take more bytes for each record.
        # After the deletion it must spread its records over the kept partitions only, as it did at first.
        before = self._run_of("baseline", "default")["bytes_per_record"]
        after = self._run_of("scaled-in", "default")["bytes_per_record"]
        assert after <= before * (1 + self.MAX_BYTES_PER_RECORD_INCREASE), \
            "The producer sends %.1f bytes for each record after the deletion, compared with %.1f before the topic " \
            "was scaled out" % (after, before)
        return results

    # ---- stages

    def _measure(self, stage, partitions, new_partitions=False):
        """Run the producers of one stage, after taking what the brokers hold while nothing is produced."""
        self.logger.info("Measuring stage %s with %d partitions" % (stage, partitions))
        time.sleep(self.SETTLE_SEC)
        footprint = {"stage": stage, "partitions": partitions, "broker": self._broker_footprint()}
        self.logger.info("Stage: %s" % json.dumps(footprint, sort_keys=True))
        self.stages.append(footprint)
        if new_partitions:
            # The first producer that writes to new partitions is slow for some seconds, so a short run writes to
            # them before the runs that are compared with the other stages.
            self._produce(stage, partitions, "first write", num_records=self.NUM_RECORDS // 6)
        self._produce(stage, partitions, "default")
        self._produce(stage, partitions, "large buffer", buffer_memory=self.LARGE_BUFFER_MEMORY)

    def _run_of(self, stage, producer):
        return [run for run in self.runs if run["stage"] == stage and run["producer"] == producer][0]

    def _add_partitions(self, partitions):
        self._topics("--alter --topic %s --partitions %d" % (self.TOPIC, partitions))
        self._wait_for_partition_count(partitions, timeout_sec=120)
        self._wait_for_topic_directories(partitions, "create the directories of the added partitions")

    def _delete_partitions(self, partitions):
        started = time.time()
        self._topics("--alter --topic %s --decrease-partitions-to %d" % (self.TOPIC, partitions))
        self._wait_for_partition_count(partitions, timeout_sec=600)
        removed = time.time()
        self._wait_for_topic_directories(partitions, "delete the directories of the removed partitions")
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

    def _wait_for_topic_directories(self, partitions, action):
        for node in self.kafka.nodes:
            wait_until(lambda: self._topic_directories(node) == partitions, timeout_sec=300, backoff_sec=2,
                       err_msg="Broker %s did not %s of %s" % (node.account.hostname, action, self.TOPIC))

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

    def _broker_cpu_seconds(self):
        """The CPU time that the broker processes have used so far, as the sum of the brokers."""
        ticks = 0
        for node in self.kafka.nodes:
            pid = self.kafka.pids(node)[0]
            ticks += self._int(node, "awk '{print $14 + $15}' /proc/%s/stat" % pid)
        return ticks / 100.0

    # ---- producer

    def _produce(self, stage, partitions, producer, buffer_memory=None, num_records=None):
        """
        Run a producer until it has sent its records, and keep what it measured together with the CPU time that
        the brokers and the consumers used for its records.
        """
        num_records = num_records or self.NUM_RECORDS
        name = "%s-%d-%s" % (stage, partitions, producer.replace(" ", "-"))
        output = "%s/producer-%s.out" % (CommandLineHost.ROOT, name)
        cmd = "%s --topic %s --num-records %d --record-size %d --throughput %d" % \
              (self._script("kafka-producer-perf-test.sh"), self.TOPIC, num_records, self.RECORD_SIZE,
               self.RECORDS_PER_SEC)
        # Random keys spread the records over all partitions, as the keys of a large key space do.
        cmd += " --key-distribution random --record-key-range %d --print-metrics" % self.KEY_RANGE
        cmd += " --command-property bootstrap.servers=%s acks=all compression.type=%s client.id=producer-%s" % \
               (self.kafka.bootstrap_servers(), self.COMPRESSION_TYPE, name)
        if buffer_memory is not None:
            # The default heap of the tool is smaller than the buffer.
            cmd = "KAFKA_HEAP_OPTS=-Xmx2G %s buffer.memory=%d" % (cmd, buffer_memory)
        cmd += " > %s 2> %s.err" % (output, output)

        run = {"stage": stage, "partitions": partitions, "producer": producer}
        consumer_cpu = self._consumer_cpu_seconds()
        run["created_from"] = self._client_time()
        broker_cpu = self._broker_cpu_seconds()
        self._run(cmd)
        broker_cpu = self._broker_cpu_seconds() - broker_cpu
        run["created_until"] = self._client_time()
        run.update(self._parse_producer_output(self._run("cat %s" % output)))
        run["broker_cpu_sec_per_million_records"] = round(broker_cpu * 1000000.0 / run["records"], 1)
        # Let the consumers read the last records before their CPU time is taken.
        time.sleep(3)
        run["consumer_cpu_sec_per_million_records"] = round(
            (self._consumer_cpu_seconds() - consumer_cpu) * 1000000.0 / run["records"], 1)
        # Each run is logged when it ends, so that the runs of a test that fails later are not lost.
        self.logger.info("Producer run: %s" % json.dumps(run, sort_keys=True))
        self.runs.append(run)
        assert run["records"] == num_records, \
            "The %s producer sent %d of %d records to the %d partitions of stage %s" % \
            (producer, run["records"], num_records, partitions, stage)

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

    def _start_consumer_groups(self):
        """
        Start one consumer group for each group protocol. Each consumer prints the timestamp of each record
        instead of its value, and a recorder counts how long after their creation the records arrive.
        """
        node = self.client.nodes[0]
        recorder = "%s/latency_recorder.py" % CommandLineHost.ROOT
        node.account.create_file(recorder, LATENCY_RECORDER)
        for protocol in self.GROUP_PROTOCOLS:
            group = "scale-in-%s" % protocol
            for index in range(self.CONSUMERS_PER_GROUP):
                # A consumer that is assigned a partition without a committed offset reads it from the beginning,
                # so that it misses no record of a partition that was added after it started.
                cmd = "%s --bootstrap-server %s --topic %s --group %s --from-beginning" % \
                      (self._script("kafka-console-consumer.sh"), self.kafka.bootstrap_servers(), self.TOPIC, group)
                # A short metadata age lets the classic group notice a change of the partition count quickly.
                cmd += " --command-property group.protocol=%s --command-property metadata.max.age.ms=5000" % protocol
                cmd += " --command-property client.id=%s-%d" % (group, index)
                cmd += " --formatter-property print.timestamp=true --formatter-property print.value=false"
                cmd = "nohup sh -c '%s 2>> %s/consumer-%s-%d.err | python3 -u %s %s/latency-%s-%d.txt' " \
                      "> /dev/null 2>&1 < /dev/null &" % \
                      (cmd, CommandLineHost.ROOT, group, index, recorder, CommandLineHost.ROOT, protocol, index)
                node.account.ssh(cmd, allow_fail=False)

    def _wait_for_consumers(self):
        """
        Wait until both groups have received every record of every producer that has run, and add to each run
        how long after their creation its records arrived at each group.
        """
        deadline = time.time() + self.CONSUME_TIMEOUT_SEC
        while True:
            recorded = self._recorded_latency()
            behind, ahead = [], []
            for run in self.runs:
                run["consumers"] = {}
                for protocol in self.GROUP_PROTOCOLS:
                    consumed = self._latency_between(recorded.get(protocol, {}), run["created_from"],
                                                     run["created_until"])
                    run["consumers"][protocol] = consumed
                    if consumed["records"] != run["records"]:
                        (behind if consumed["records"] < run["records"] else ahead).append(
                            "the %s group received %d of the %d records that the %s producer sent to the %d "
                            "partitions of stage %s" % (protocol, consumed["records"], run["records"],
                                                        run["producer"], run["partitions"], run["stage"]))
            if not behind or time.time() >= deadline:
                break
            time.sleep(2)
        if ahead:
            # A group may receive a record again after a rebalance.
            self.logger.warn("Records arrived more than once: %s" % "; ".join(ahead))
        assert not behind, "After %d seconds, %s" % (self.CONSUME_TIMEOUT_SEC, "; ".join(behind))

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
