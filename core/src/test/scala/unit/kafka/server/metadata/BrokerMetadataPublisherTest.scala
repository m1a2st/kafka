/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka.server.metadata

import kafka.coordinator.transaction.TransactionCoordinator

import java.util.Collections.{singleton, singletonList, singletonMap}
import java.util.{Optional, OptionalInt, Properties}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import kafka.server.share.SharePartitionManager
import kafka.server.{BrokerServer, KafkaConfig, ReplicaManager}
import kafka.utils.TestUtils
import org.apache.kafka.clients.admin.AlterConfigOp.OpType.SET
import org.apache.kafka.clients.admin.{AlterConfigOp, ConfigEntry, NewTopic}
import org.apache.kafka.common.{TopicPartition, Uuid}
import org.apache.kafka.common.compress.Compression
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.config.ConfigResource.Type.BROKER
import org.apache.kafka.common.internals.Topic
import org.apache.kafka.common.metadata.{FeatureLevelRecord, PartitionRecord, RemovePartitionRecord, RemoveTopicRecord, TopicRecord}
import org.apache.kafka.common.protocol.ApiMessage
import org.apache.kafka.common.record.internal.{MemoryRecords, SimpleRecord}
import org.apache.kafka.common.test.{KafkaClusterTestKit, TestKitNodes}
import org.apache.kafka.common.utils.internals.Exit
import org.apache.kafka.coordinator.group.GroupCoordinator
import org.apache.kafka.coordinator.share.ShareCoordinator
import org.apache.kafka.image.{AclsImage, ClientQuotasImage, ClusterImageFixtures, ConfigurationsImage, DelegationTokenImage, FeaturesImage, MetadataDelta, MetadataImage, MetadataImageFixtures, MetadataProvenance, ProducerIdsImage, ScramImage, TopicsImage}
import org.apache.kafka.image.loader.LogDeltaManifest
import org.apache.kafka.metadata.{KRaftMetadataCache, PartitionDrain}
import org.apache.kafka.metadata.publisher.{AclPublisher, DelegationTokenPublisher, DynamicClientQuotaPublisher, DynamicTopicClusterQuotaPublisher, ScramPublisher}
import org.apache.kafka.network.SocketServerConfigs
import org.apache.kafka.raft.LeaderAndEpoch
import org.apache.kafka.server.common.{KRaftVersion, MetadataVersion, ShareVersion}
import org.apache.kafka.server.fault.FaultHandler
import org.apache.kafka.storage.internals.epoch.LeaderEpochFileCache
import org.apache.kafka.storage.internals.log.{LogManager, UnifiedLog}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertNotNull, assertTrue}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.mockito.ArgumentMatchers.any
import org.mockito.{ArgumentCaptor, Mockito}
import org.mockito.Mockito.{doThrow, mock, never, verify, when}
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer

import java.util
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters.RichOption

class BrokerMetadataPublisherTest {
  val exitException = new AtomicReference[Throwable](null)

  @BeforeEach
  def setUp(): Unit = {
    Exit.setExitProcedure((code, _) => exitException.set(new RuntimeException(s"Exit $code")))
    Exit.setHaltProcedure((code, _) => exitException.set(new RuntimeException(s"Halt $code")))
  }

  @AfterEach
  def tearDown(): Unit = {
    Exit.resetExitProcedure()
    Exit.resetHaltProcedure()
    val exception = exitException.get()
    if (exception != null) {
      throw exception
    }
  }

  @Test
  def testGetTopicDelta(): Unit = {
    assert(BrokerMetadataPublisher.getTopicDelta(
      "not-a-topic",
      MetadataImageFixtures.IMAGE1,
      MetadataImageFixtures.DELTA1).isEmpty, "Expected no delta for unknown topic")

    assert(BrokerMetadataPublisher.getTopicDelta(
      "foo",
      MetadataImageFixtures.IMAGE1,
      MetadataImageFixtures.DELTA1).isEmpty, "Expected no delta for deleted topic")

    assert(BrokerMetadataPublisher.getTopicDelta(
      "bar",
      MetadataImageFixtures.IMAGE1,
      MetadataImageFixtures.DELTA1).isDefined, "Expected to see delta for changed topic")
  }

  private def newMockDynamicConfigPublisher(
    broker: BrokerServer,
    errorHandler: FaultHandler
  ): DynamicConfigPublisher = {
    Mockito.spy(new DynamicConfigPublisher(
      conf = broker.config,
      faultHandler = errorHandler,
      dynamicConfigHandlers = broker.dynamicConfigHandlers.toMap,
      nodeType = "broker"))
  }

  @Test
  def testReloadUpdatedFilesWithoutConfigChange(): Unit = {
    val cluster = new KafkaClusterTestKit.Builder(
      new TestKitNodes.Builder().
        setNumBrokerNodes(1).
        setNumControllerNodes(1).build()).build()
    try {
      cluster.format()
      cluster.startup()
      cluster.waitForReadyBrokers()
      val broker = cluster.brokers().values().iterator().next()
      val publisher = newMockDynamicConfigPublisher(broker, cluster.nonFatalFaultHandler())

      val numTimesReloadCalled = new AtomicInteger(0)
      Mockito.when(publisher.reloadUpdatedFilesWithoutConfigChange(any[Properties]())).
        thenAnswer(new Answer[Unit]() {
          override def answer(invocation: InvocationOnMock): Unit = numTimesReloadCalled.addAndGet(1)
        })
      broker.brokerMetadataPublisher.dynamicConfigPublisher = publisher
      val admin = cluster.admin()
      try {
        assertEquals(0, numTimesReloadCalled.get())
        admin.incrementalAlterConfigs(singletonMap(
          new ConfigResource(BROKER, ""),
          singleton(new AlterConfigOp(new ConfigEntry(SocketServerConfigs.MAX_CONNECTIONS_CONFIG, "123"), SET)))).all().get()
        TestUtils.waitUntilTrue(() => numTimesReloadCalled.get() == 0,
          "numTimesConfigured never reached desired value")

        // Setting the foo.bar.test.configuration to 1 will still trigger reconfiguration because
        // reloadUpdatedFilesWithoutConfigChange will be called.
        admin.incrementalAlterConfigs(singletonMap(
          new ConfigResource(BROKER, broker.config.nodeId.toString),
          singleton(new AlterConfigOp(new ConfigEntry(SocketServerConfigs.MAX_CONNECTIONS_CONFIG, "123"), SET)))).all().get()
        TestUtils.waitUntilTrue(() => numTimesReloadCalled.get() == 1,
          "numTimesConfigured never reached desired value")
      } finally {
        admin.close()
      }
    } finally {
      cluster.close()
    }
  }

  @Test
  def testExceptionInUpdateCoordinator(): Unit = {
    val cluster = new KafkaClusterTestKit.Builder(
      new TestKitNodes.Builder().
        setNumBrokerNodes(1).
        setNumControllerNodes(1).
        setBootstrapMetadataVersion(MetadataVersion.IBP_3_7_IV1).
        build()).
      build()
    try {
      cluster.format()
      cluster.startup()
      cluster.waitForReadyBrokers()
      val broker = cluster.brokers().values().iterator().next()
      TestUtils.retry(60000) {
        assertNotNull(broker.brokerMetadataPublisher)
      }
      val publisher = Mockito.spy(broker.brokerMetadataPublisher)
      doThrow(new RuntimeException("injected failure")).when(publisher).updateCoordinator(any(), any(), any(), any(), any())
      broker.sharedServer.loader.removeAndClosePublisher(broker.brokerMetadataPublisher).get(1, TimeUnit.MINUTES)
      broker.metadataPublishers.remove(broker.brokerMetadataPublisher)
      broker.sharedServer.loader.installPublishers(List(publisher).asJava).get(1, TimeUnit.MINUTES)
      val admin = cluster.admin()
      try {
        admin.createTopics(singletonList(new NewTopic("foo", 1, 1.toShort))).all().get()
      } finally {
        admin.close()
      }
      TestUtils.retry(60000) {
        assertTrue(Option(cluster.nonFatalFaultHandler().firstException()).
          flatMap(e => Option(e.getMessage)).getOrElse("(none)").contains("injected failure"))
      }
    } finally {
      cluster.nonFatalFaultHandler().setIgnore(true)
      cluster.close()
    }
  }

  @Test
  def testGroupCoordinatorTopicDeletion(): Unit = {
    val config = KafkaConfig.fromProps(TestUtils.createBrokerConfig(0))
    val metadataCache = new KRaftMetadataCache(0, () => KRaftVersion.KRAFT_VERSION_1)
    val logManager = mock(classOf[LogManager])
    val replicaManager = mock(classOf[ReplicaManager])
    val groupCoordinator = mock(classOf[GroupCoordinator])
    val faultHandler = mock(classOf[FaultHandler])

    val metadataPublisher = new BrokerMetadataPublisher(
      config,
      metadataCache,
      logManager,
      replicaManager,
      groupCoordinator,
      mock(classOf[TransactionCoordinator]),
      mock(classOf[ShareCoordinator]),
      mock(classOf[SharePartitionManager]),
      mock(classOf[DynamicConfigPublisher]),
      mock(classOf[DynamicClientQuotaPublisher]),
      mock(classOf[DynamicTopicClusterQuotaPublisher]),
      mock(classOf[ScramPublisher]),
      mock(classOf[DelegationTokenPublisher]),
      mock(classOf[AclPublisher]),
      faultHandler,
      faultHandler
    )

    val topicId = Uuid.randomUuid()
    var delta = new MetadataDelta.Builder()
      .setImage(MetadataImage.EMPTY)
      .build()
    delta.replay(new TopicRecord()
      .setName(Topic.GROUP_METADATA_TOPIC_NAME)
      .setTopicId(topicId)
    )
    delta.replay(new PartitionRecord()
      .setTopicId(topicId)
      .setPartitionId(0)
      .setLeader(config.brokerId)
    )
    delta.replay(new PartitionRecord()
      .setTopicId(topicId)
      .setPartitionId(1)
      .setLeader(config.brokerId)
    )
    val image = delta.apply(MetadataProvenance.EMPTY)

    delta = new MetadataDelta.Builder()
      .setImage(image)
      .build()
    delta.replay(new RemoveTopicRecord()
      .setTopicId(topicId)
    )

    metadataPublisher.onMetadataUpdate(delta, delta.apply(MetadataProvenance.EMPTY),
      LogDeltaManifest.newBuilder()
        .provenance(MetadataProvenance.EMPTY)
        .leaderAndEpoch(LeaderAndEpoch.UNKNOWN)
        .numBatches(1)
        .elapsedNs(100)
        .numBytes(42)
        .build())

    verify(groupCoordinator).onResignation(0, OptionalInt.empty())
    verify(groupCoordinator).onResignation(1, OptionalInt.empty())
  }

  @Test
  def testNewImagePushedToGroupCoordinator(): Unit = {
    val config = KafkaConfig.fromProps(TestUtils.createBrokerConfig(0))
    val metadataCache = new KRaftMetadataCache(0, () => KRaftVersion.KRAFT_VERSION_1)
    val logManager = mock(classOf[LogManager])
    val replicaManager = mock(classOf[ReplicaManager])
    val groupCoordinator = mock(classOf[GroupCoordinator])
    val faultHandler = mock(classOf[FaultHandler])

    val metadataPublisher = new BrokerMetadataPublisher(
      config,
      metadataCache,
      logManager,
      replicaManager,
      groupCoordinator,
      mock(classOf[TransactionCoordinator]),
      mock(classOf[ShareCoordinator]),
      mock(classOf[SharePartitionManager]),
      mock(classOf[DynamicConfigPublisher]),
      mock(classOf[DynamicClientQuotaPublisher]),
      mock(classOf[DynamicTopicClusterQuotaPublisher]),
      mock(classOf[ScramPublisher]),
      mock(classOf[DelegationTokenPublisher]),
      mock(classOf[AclPublisher]),
      faultHandler,
      faultHandler,
    )

    val image = MetadataImage.EMPTY
    val delta = new MetadataDelta.Builder()
      .setImage(image)
      .build()

    metadataPublisher.onMetadataUpdate(delta, image,
      LogDeltaManifest.newBuilder()
        .provenance(MetadataProvenance.EMPTY)
        .leaderAndEpoch(LeaderAndEpoch.UNKNOWN)
        .numBatches(1)
        .elapsedNs(100)
        .numBytes(42)
        .build())

    verify(groupCoordinator).onMetadataUpdate(delta, image)
  }

  @Test
  def testNewShareVersionPushedToSharePartitionManager(): Unit = {
    val sharePartitionManager = mock(classOf[SharePartitionManager])
    val faultHandler = mock(classOf[FaultHandler])

    val metadataPublisher = new BrokerMetadataPublisher(
      KafkaConfig.fromProps(TestUtils.createBrokerConfig(0)),
      new KRaftMetadataCache(0, () => KRaftVersion.KRAFT_VERSION_1),
      mock(classOf[LogManager]),
      mock(classOf[ReplicaManager]),
      mock(classOf[GroupCoordinator]),
      mock(classOf[TransactionCoordinator]),
      mock(classOf[ShareCoordinator]),
      sharePartitionManager,
      mock(classOf[DynamicConfigPublisher]),
      mock(classOf[DynamicClientQuotaPublisher]),
      mock(classOf[DynamicTopicClusterQuotaPublisher]),
      mock(classOf[ScramPublisher]),
      mock(classOf[DelegationTokenPublisher]),
      mock(classOf[AclPublisher]),
      faultHandler,
      faultHandler
    )

    val featuresImage = new FeaturesImage(
      util.Map.of(
        MetadataVersion.FEATURE_NAME, MetadataVersion.latestTesting().featureLevel(),
        ShareVersion.FEATURE_NAME, ShareVersion.SV_1.featureLevel()
      ),
      MetadataVersion.latestTesting())

    val image = new MetadataImage(
      MetadataProvenance.EMPTY,
      featuresImage,
      ClusterImageFixtures.IMAGE1,
      TopicsImage.EMPTY,
      ConfigurationsImage.EMPTY,
      ClientQuotasImage.EMPTY,
      ProducerIdsImage.EMPTY,
      AclsImage.EMPTY,
      ScramImage.EMPTY,
      DelegationTokenImage.EMPTY
    )

    // Share version 1 is getting passed to features delta.
    val delta = new MetadataDelta.Builder()
      .setImage(image)
      .build()
    delta.replay(new FeatureLevelRecord().setName(ShareVersion.FEATURE_NAME).setFeatureLevel(1))

    metadataPublisher.onMetadataUpdate(
      delta,
      image,
      LogDeltaManifest.newBuilder().
        provenance(MetadataProvenance.EMPTY).
        leaderAndEpoch(new LeaderAndEpoch(OptionalInt.of(1), 1)).
        numBatches(1).
        elapsedNs(1L).
        numBytes(1).
        build()
    )

    // SharePartitionManager is receiving the latest changes.
    verify(sharePartitionManager).onShareVersionToggle(any())
  }

  // ---------------------------------------------------------------------------------------------------------
  // Partition deletion: logs that hold the data of a removed partition are set aside at startup
  // ---------------------------------------------------------------------------------------------------------

  private val strayTestBrokerId = 0
  private val strayTestTopic = "foo"
  private val strayTestTopicId = Uuid.fromString("fFJBx0OmQG-UqeaT6YaSwA")

  private def newPublisher(logManager: LogManager, faultHandler: FaultHandler): BrokerMetadataPublisher = {
    new BrokerMetadataPublisher(
      KafkaConfig.fromProps(TestUtils.createBrokerConfig(strayTestBrokerId)),
      new KRaftMetadataCache(strayTestBrokerId, () => KRaftVersion.KRAFT_VERSION_1),
      logManager,
      mock(classOf[ReplicaManager]),
      mock(classOf[GroupCoordinator]),
      mock(classOf[TransactionCoordinator]),
      mock(classOf[ShareCoordinator]),
      mock(classOf[SharePartitionManager]),
      mock(classOf[DynamicConfigPublisher]),
      mock(classOf[DynamicClientQuotaPublisher]),
      mock(classOf[DynamicTopicClusterQuotaPublisher]),
      mock(classOf[ScramPublisher]),
      mock(classOf[DelegationTokenPublisher]),
      mock(classOf[AclPublisher]),
      faultHandler,
      faultHandler
    )
  }

  /**
   * Publishes the image that the records result in as the first metadata of a starting broker.
   */
  private def publishInitialMetadata(publisher: BrokerMetadataPublisher, records: Seq[ApiMessage]): MetadataImage = {
    val delta = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build()
    records.foreach(delta.replay)
    val image = delta.apply(MetadataProvenance.EMPTY)
    publisher.onMetadataUpdate(delta, image,
      LogDeltaManifest.newBuilder()
        .provenance(MetadataProvenance.EMPTY)
        .leaderAndEpoch(LeaderAndEpoch.UNKNOWN)
        .numBatches(1)
        .elapsedNs(100)
        .numBytes(42)
        .build())
    image
  }

  /**
   * Starts a broker with the image that the records result in, and returns the check with which the
   * LogManager decides at startup whether a log that it found on disk is stray.
   */
  private def strayLogCheckAtStartup(records: ApiMessage*): java.util.function.Function[UnifiedLog, java.lang.Boolean] = {
    val logManager = mock(classOf[LogManager])
    val faultHandler = mock(classOf[FaultHandler])
    publishInitialMetadata(newPublisher(logManager, faultHandler), records)

    val isStray: ArgumentCaptor[java.util.function.Function[UnifiedLog, java.lang.Boolean]] =
      ArgumentCaptor.forClass(classOf[java.util.function.Function[UnifiedLog, java.lang.Boolean]])
    verify(logManager).startup(any(), isStray.capture())
    verify(faultHandler, never()).handleFault(any(), any())
    isStray.getValue
  }

  private def strayTestTopicRecord: TopicRecord = new TopicRecord().setName(strayTestTopic).setTopicId(strayTestTopicId)

  private def strayTestPartitionRecord(partitionId: Int, replicas: Seq[Int] = Seq(strayTestBrokerId, 1)): PartitionRecord =
    new PartitionRecord().setTopicId(strayTestTopicId).setPartitionId(partitionId)
      .setReplicas(replicas.map(Int.box).asJava).setIsr(replicas.map(Int.box).asJava)
      .setLeader(replicas.head).setLeaderEpoch(0).setPartitionEpoch(0)

  /**
   * A log that the broker found on disk. `latestEpoch` is the latest leader epoch of its records, or -1 if the
   * log has no leader epoch.
   */
  private def logOnDisk(
    partitionId: Int,
    latestEpoch: Int,
    logStartOffset: Long,
    logEndOffset: Long,
    topicId: Option[Uuid] = Some(strayTestTopicId)
  ): UnifiedLog = {
    val log = mock(classOf[UnifiedLog])
    val leaderEpochCache = mock(classOf[LeaderEpochFileCache])
    when(log.topicId()).thenReturn(topicId.toJava)
    when(log.topicPartition()).thenReturn(new TopicPartition(strayTestTopic, partitionId))
    when(log.leaderEpochCache()).thenReturn(leaderEpochCache)
    when(leaderEpochCache.latestEpoch()).thenReturn(
      if (latestEpoch < 0) Optional.empty[Integer]() else Optional.of(latestEpoch: Integer))
    when(log.logStartOffset()).thenReturn(logStartOffset)
    when(log.logEndOffset()).thenReturn(logEndOffset)
    log
  }

  @ParameterizedTest(name = "startLeaderEpoch={0}, latestLogEpoch={1}, logStartOffset={2}, logEndOffset={3} -> stray={4}")
  @CsvSource(Array(
    // The ID was never removed: every log of an assigned replica is adopted.
    "0, 0, 0, 5, false",
    "0, 4, 0, 5, false",
    "0, -1, 0, 5, false",
    "0, -1, 0, 0, false",
    // The ID was created again at leader epoch 3: a log whose latest epoch is lower holds only removed data.
    "3, 0, 0, 5, true",
    "3, 2, 0, 5, true",
    "3, 2, 5, 5, true",
    "1, 0, 0, 1, true",
    // A log with a record of the recreated partition is a replica of it.
    "3, 3, 5, 8, false",
    "3, 7, 5, 8, false",
    "1, 1, 0, 1, false",
    // A log without any leader epoch is safe to adopt only if it is empty.
    "3, -1, 0, 0, false",
    "3, -1, 5, 5, false",
    "3, -1, 0, 5, true"))
  def testLogHoldingRemovedDataIsStrayAtStartup(
    startLeaderEpoch: Int,
    latestLogEpoch: Int,
    logStartOffset: Long,
    logEndOffset: Long,
    expectedStray: Boolean
  ): Unit = {
    val isStray = strayLogCheckAtStartup(
      strayTestTopicRecord,
      strayTestPartitionRecord(0),
      strayTestPartitionRecord(1).setLeaderEpoch(Math.max(startLeaderEpoch, latestLogEpoch))
        .setStartLeaderEpoch(startLeaderEpoch).setStartOffset(if (startLeaderEpoch > 0) 5L else 0L))

    assertEquals(expectedStray, isStray.apply(logOnDisk(1, latestLogEpoch, logStartOffset, logEndOffset)))
    // The log of the partition that was never removed is adopted whatever its epochs are.
    assertFalse(isStray.apply(logOnDisk(0, latestLogEpoch, logStartOffset, logEndOffset)))
  }

  @Test
  def testLogOfRemovedPartitionIsStrayAtStartup(): Unit = {
    // The partition was removed while the broker was down and its ID was not created again. The image that the
    // broker starts with still has the topic, without the partition.
    val isStray = strayLogCheckAtStartup(
      strayTestTopicRecord,
      strayTestPartitionRecord(0),
      strayTestPartitionRecord(1),
      PartitionDrain.start(0L, 0L, 0L).confirmed(0).seal().withFinalOffset(5L).toRecord(strayTestTopicId, 1),
      new RemovePartitionRecord().setTopicId(strayTestTopicId).setPartitionId(1).setFinalOffset(5L))

    assertTrue(isStray.apply(logOnDisk(1, latestEpoch = 0, logStartOffset = 0L, logEndOffset = 5L)))
    assertTrue(isStray.apply(logOnDisk(1, latestEpoch = -1, logStartOffset = 0L, logEndOffset = 0L)))
    assertFalse(isStray.apply(logOnDisk(0, latestEpoch = 0, logStartOffset = 0L, logEndOffset = 5L)))
  }

  @Test
  def testLogOfDrainingPartitionIsNotStrayAtStartup(): Unit = {
    // A draining partition is retained until it is removed: its replicas keep their logs in every step.
    val fenced = PartitionDrain.start(0L, 0L, 3600000L)
    val isStray = strayLogCheckAtStartup(
      strayTestTopicRecord,
      strayTestPartitionRecord(0),
      strayTestPartitionRecord(1),
      strayTestPartitionRecord(2),
      strayTestPartitionRecord(3),
      strayTestPartitionRecord(4),
      PartitionDrain.start(0L, 600000L, 3600000L).toRecord(strayTestTopicId, 1),
      fenced.toRecord(strayTestTopicId, 2),
      fenced.confirmed(0).seal().toRecord(strayTestTopicId, 3),
      fenced.confirmed(0).seal().withFinalOffset(5L).toRecord(strayTestTopicId, 4))

    (0 to 4).foreach { partitionId =>
      assertFalse(isStray.apply(logOnDisk(partitionId, latestEpoch = 0, logStartOffset = 0L, logEndOffset = 5L)),
        s"partition $partitionId")
    }
  }

  @Test
  def testLogOfRecreatedPartitionAssignedToOtherBrokersIsStrayAtStartup(): Unit = {
    val isStray = strayLogCheckAtStartup(
      strayTestTopicRecord,
      strayTestPartitionRecord(0),
      strayTestPartitionRecord(1, replicas = Seq(1, 2)).setLeaderEpoch(3).setStartLeaderEpoch(3).setStartOffset(5L))

    // The existing rule applies before the leader epochs are looked at: this broker is not a replica.
    assertTrue(isStray.apply(logOnDisk(1, latestEpoch = 3, logStartOffset = 5L, logEndOffset = 8L)))
    assertTrue(isStray.apply(logOnDisk(1, latestEpoch = 0, logStartOffset = 0L, logEndOffset = 5L)))
  }

  @Test
  def testLogWithoutTopicIdOrOfUnknownTopicIsStrayAtStartup(): Unit = {
    val isStray = strayLogCheckAtStartup(
      strayTestTopicRecord,
      strayTestPartitionRecord(0).setLeaderEpoch(3).setStartLeaderEpoch(3).setStartOffset(5L))

    assertTrue(isStray.apply(logOnDisk(0, latestEpoch = 3, logStartOffset = 5L, logEndOffset = 8L, topicId = None)))
    assertTrue(isStray.apply(logOnDisk(0, latestEpoch = 3, logStartOffset = 5L, logEndOffset = 8L,
      topicId = Some(Uuid.randomUuid()))))
    assertFalse(isStray.apply(logOnDisk(0, latestEpoch = 3, logStartOffset = 5L, logEndOffset = 8L)))
  }

  @Test
  def testLogHoldingRemovedDataIsSetAsideAtStartup(): Unit = {
    val logDir = TestUtils.tempDir()
    val retained = new TopicPartition(strayTestTopic, 0)
    val recreated = new TopicPartition(strayTestTopic, 1)

    // Before it went down, the broker hosted both partitions and wrote records of leader epoch 0 to them.
    val previousLogManager = TestUtils.createLogManager(Seq(logDir))
    try {
      previousLogManager.startup(util.Set.of())
      Seq(retained, recreated).foreach { tp =>
        val log = previousLogManager.getOrCreateLog(tp, Optional.of(strayTestTopicId))
        log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE, new SimpleRecord("before".getBytes),
          new SimpleRecord("the".getBytes), new SimpleRecord("removal".getBytes)), 0)
      }
    } finally {
      previousLogManager.shutdown()
    }

    // While it was down, partition 1 was removed at offset 3 and its ID was created again. The broker starts
    // without a previous image, so only the leader epochs of the log reveal that it holds removed data.
    val logManager = TestUtils.createLogManager(Seq(logDir))
    val faultHandler = mock(classOf[FaultHandler])
    try {
      publishInitialMetadata(newPublisher(logManager, faultHandler), Seq(
        strayTestTopicRecord,
        strayTestPartitionRecord(0),
        strayTestPartitionRecord(1).setLeaderEpoch(1).setStartLeaderEpoch(1).setStartOffset(3L)))

      verify(faultHandler, never()).handleFault(any(), any())
      assertTrue(logManager.getLog(retained).isPresent)
      assertEquals(3L, logManager.getLog(retained).get.logEndOffset)
      // The log is moved aside rather than deleted, like every stray log at startup.
      assertTrue(logManager.getLog(recreated).isEmpty)
      val strayDirs = logDir.listFiles().filter(_.getName.endsWith(UnifiedLog.STRAY_DIR_SUFFIX))
      assertEquals(1, strayDirs.length, logDir.listFiles().map(_.getName).mkString(", "))
      assertTrue(strayDirs.head.getName.startsWith(s"$strayTestTopic-1."), strayDirs.head.getName)
      assertFalse(logDir.listFiles().exists(_.getName == s"$strayTestTopic-1"))
    } finally {
      logManager.shutdown()
    }
  }
}
