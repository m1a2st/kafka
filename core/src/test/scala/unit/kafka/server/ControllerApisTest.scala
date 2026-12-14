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

package kafka.server

import kafka.network.RequestChannel
import org.apache.kafka.server.quota.QuotaFactory.QuotaManagers
import org.apache.kafka.clients.admin.AlterConfigOp
import org.apache.kafka.common.Uuid.ZERO_UUID
import org.apache.kafka.common.acl.{AccessControlEntry, AclBinding, AclOperation, AclPermissionType}
import org.apache.kafka.common.config.{ConfigResource, TopicConfig}
import org.apache.kafka.common.errors._
import org.apache.kafka.common.internals.{Plugin, Topic}
import org.apache.kafka.common.memory.MemoryPool
import org.apache.kafka.common.message.AlterConfigsRequestData.{AlterConfigsResource => OldAlterConfigsResource, AlterableConfig => OldAlterableConfig}
import org.apache.kafka.common.message.AlterConfigsResponseData.{AlterConfigsResourceResponse => OldAlterConfigsResourceResponse}
import org.apache.kafka.common.message.ApiMessageType.ListenerType
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic
import org.apache.kafka.common.message.CreatePartitionsResponseData.CreatePartitionsTopicResult
import org.apache.kafka.common.message.DeletePartitionsRequestData.DeletePartitionsTopic
import org.apache.kafka.common.message.DeletePartitionsResponseData.DeletePartitionsTopicResult
import org.apache.kafka.common.message.CreateTopicsRequestData.{CreatableTopic, CreatableTopicCollection}
import org.apache.kafka.common.message.CreateTopicsResponseData.CreatableTopicResult
import org.apache.kafka.common.message.DeleteTopicsRequestData.DeleteTopicState
import org.apache.kafka.common.message.DeleteTopicsResponseData.DeletableTopicResult
import org.apache.kafka.common.message.IncrementalAlterConfigsRequestData.{AlterConfigsResource, AlterConfigsResourceCollection, AlterableConfig, AlterableConfigCollection}
import org.apache.kafka.common.message.IncrementalAlterConfigsResponseData.AlterConfigsResourceResponse
import org.apache.kafka.common.message._
import org.apache.kafka.common.network.{ClientInformation, ListenerName}
import org.apache.kafka.common.protocol.Errors._
import org.apache.kafka.common.protocol.{ApiKeys, ApiMessage, Errors, MessageUtil}
import org.apache.kafka.common.requests._
import org.apache.kafka.common.resource.{PatternType, Resource, ResourcePattern, ResourceType}
import org.apache.kafka.common.security.auth.{KafkaPrincipal, SecurityProtocol}
import org.apache.kafka.common.test.MockController
import org.apache.kafka.common.utils.MockTime
import org.apache.kafka.common.{ElectionType, Uuid}
import org.apache.kafka.common.requests.RequestHeader
import org.apache.kafka.controller.ControllerRequestContextUtil.ANONYMOUS_CONTEXT
import org.apache.kafka.controller.{Controller, ControllerRequestContext, ResultOrError}
import org.apache.kafka.image.publisher.ControllerRegistrationsPublisher
import org.apache.kafka.metadata.KRaftMetadataCache
import org.apache.kafka.network.{Request, Session, SocketServerConfigs}
import org.apache.kafka.network.metrics.RequestChannelMetrics
import org.apache.kafka.raft.{KRaftConfigs, QuorumConfig, RaftManager}
import org.apache.kafka.server.SimpleApiVersionManager
import org.apache.kafka.server.authorizer.{AclCreateResult, Action, AuthorizableRequestContext, AuthorizationResult, Authorizer}
import org.apache.kafka.server.common.{ApiMessageAndVersion, FinalizedFeatures, KRaftVersion, MetadataVersion, ProducerIdsBlock, RequestLocal}
import org.apache.kafka.server.config.ServerConfigs
import org.apache.kafka.server.quota.{ClientQuotaManager, ClientRequestQuotaManager, ControllerMutationQuota, ControllerMutationQuotaManager, ReplicationQuotaManager}
import org.apache.kafka.storage.internals.log.CleanerConfig
import org.apache.kafka.test.TestUtils
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.ArgumentMatchers._
import org.mockito.Mockito._
import org.mockito.{ArgumentCaptor, ArgumentMatchers}
import org.slf4j.LoggerFactory

import java.net.InetAddress
import java.util
import java.util.Collections.{singleton, singletonList, singletonMap}
import java.util.concurrent.{CompletableFuture, CompletionStage, ExecutionException, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import java.util.{Collections, Optional, Properties}
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

class ControllerApisTest {
  val logger = LoggerFactory.getLogger(classOf[ControllerApisTest])

  object MockControllerMutationQuota {
    val errorMessage = "quota exceeded in test"
    var throttleTimeMs = 1000
  }

  case class MockControllerMutationQuota(quota: Int) extends ControllerMutationQuota {
    var permitsRecorded = 0.0

    override def isExceeded: Boolean = permitsRecorded > quota

    override def record(permits: Double): Unit = {
      if (permits >= 0) {
        permitsRecorded += permits
        if (isExceeded)
          throw new ThrottlingQuotaExceededException(throttleTime, MockControllerMutationQuota.errorMessage)
      }
    }

    override def throttleTime: Int = if (isExceeded) MockControllerMutationQuota.throttleTimeMs else 0
  }

  private val nodeId = 1
  private val brokerRack = "Rack1"
  private val clientID = "Client1"
  private val requestChannelMetrics: RequestChannelMetrics = mock(classOf[RequestChannelMetrics])
  private val requestChannel: RequestChannel = mock(classOf[RequestChannel])
  private val time = new MockTime
  private val clientQuotaManager: ClientQuotaManager = mock(classOf[ClientQuotaManager])
  private val clientRequestQuotaManager: ClientRequestQuotaManager = mock(classOf[ClientRequestQuotaManager])
  private val neverThrottlingClientControllerQuotaManager: ControllerMutationQuotaManager = mock(classOf[ControllerMutationQuotaManager])
  when(neverThrottlingClientControllerQuotaManager.newQuotaFor(
    any(classOf[Session]),
    any(classOf[RequestHeader]),
    any(classOf[Short])
  )).thenReturn(
    MockControllerMutationQuota(Integer.MAX_VALUE) // never throttles
  )
  private val alwaysThrottlingClientControllerQuotaManager: ControllerMutationQuotaManager = mock(classOf[ControllerMutationQuotaManager])
  when(alwaysThrottlingClientControllerQuotaManager.newQuotaFor(
    any(classOf[Session]),
    any(classOf[RequestHeader]),
    any(classOf[Short])
  )).thenReturn(
    MockControllerMutationQuota(0) // always throttles
  )
  private val replicaQuotaManager: ReplicationQuotaManager = mock(classOf[ReplicationQuotaManager])
  private val raftManager: RaftManager[ApiMessageAndVersion] = mock(classOf[RaftManager[ApiMessageAndVersion]])
  private val metadataCache: KRaftMetadataCache = new KRaftMetadataCache(0, () => KRaftVersion.KRAFT_VERSION_0)

  private val quotasNeverThrottleControllerMutations = new QuotaManagers(
    clientQuotaManager,
    clientQuotaManager,
    clientRequestQuotaManager,
    neverThrottlingClientControllerQuotaManager,
    replicaQuotaManager,
    replicaQuotaManager,
    replicaQuotaManager,
    replicaQuotaManager,
    Optional.empty())

  private val quotasAlwaysThrottleControllerMutations = new QuotaManagers(
    clientQuotaManager,
    clientQuotaManager,
    clientRequestQuotaManager,
    alwaysThrottlingClientControllerQuotaManager,
    replicaQuotaManager,
    replicaQuotaManager,
    replicaQuotaManager,
    replicaQuotaManager,
    Optional.empty())

  private var controllerApis: ControllerApis = _

  private def createControllerApis(authorizer: Option[Plugin[Authorizer]],
                                   controller: Controller,
                                   props: Properties = new Properties(),
                                   throttle: Boolean = false): ControllerApis = {
    props.put(KRaftConfigs.NODE_ID_CONFIG, nodeId: java.lang.Integer)
    props.put(KRaftConfigs.PROCESS_ROLES_CONFIG, "controller")
    props.put(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG, "CONTROLLER")
    props.put(SocketServerConfigs.LISTENERS_CONFIG, "CONTROLLER://:9092")
    props.put(QuorumConfig.QUORUM_VOTERS_CONFIG, s"$nodeId@localhost:9092")
    new ControllerApis(
      requestChannel,
      authorizer,
      if (throttle) quotasAlwaysThrottleControllerMutations else quotasNeverThrottleControllerMutations,
      time,
      controller,
      raftManager,
      new KafkaConfig(props),
      "JgxuGe9URy-E-ceaL04lEw",
      new ControllerRegistrationsPublisher(),
      new SimpleApiVersionManager(
        ListenerType.CONTROLLER,
        true,
        () => FinalizedFeatures.fromMetadataVersion(MetadataVersion.latestTesting())),
      metadataCache
    )
  }

  /**
   * Build a Request from the AbstractRequest
   *
   * @param request - AbstractRequest
   * @param listenerName - Default listener for the RequestChannel
   * @tparam T - Type of AbstractRequest
   * @return
   */
  private def buildRequest[T <: AbstractRequest](
    request: AbstractRequest,
    listenerName: ListenerName = ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT)
  ): Request = {
    val buffer = request.serializeWithHeader(new RequestHeader(request.apiKey, request.version, clientID, 0))

    // read the header from the buffer first so that the body can be read next from the Request constructor
    val header = RequestHeader.parse(buffer)
    val context = new RequestContext(header, "1", InetAddress.getLocalHost, KafkaPrincipal.ANONYMOUS,
      listenerName, SecurityProtocol.PLAINTEXT, ClientInformation.EMPTY, false)
    new Request(1, context, 0, MemoryPool.NONE, buffer, requestChannelMetrics)
  }

  def createDenyAllAuthorizer(): Plugin[Authorizer] = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(
      any(classOf[AuthorizableRequestContext]),
      any(classOf[java.util.List[Action]])
    )).thenReturn(
      singletonList(AuthorizationResult.DENIED)
    )
    Plugin.wrapInstance(authorizer, null, "authorizer.class.name")
  }

  @Test
  def testUnauthorizedFetch(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleFetch(buildRequest(new FetchRequest(new FetchRequestData(), 12)))
    })
  }

  @Test
  def testFetchSentToKRaft(): Unit = {
    when(
      raftManager.handleRequest(
        any(classOf[RequestContext]),
        any(classOf[RequestHeader]),
        any(classOf[ApiMessage]),
        any(classOf[Long])
      )
    ).thenReturn(
      new CompletableFuture[ApiMessage]()
    )

    controllerApis = createControllerApis(None, new MockController.Builder().build())
    controllerApis.handleFetch(buildRequest(new FetchRequest(new FetchRequestData(), 12)))

    verify(raftManager).handleRequest(
      ArgumentMatchers.any(),
      ArgumentMatchers.any(),
      ArgumentMatchers.any(),
      ArgumentMatchers.any()
    )
  }

  @Test
  def testFetchLocalTimeComputedCorrectly(): Unit = {
    val localTimeDurationMs = 5
    val initialTimeNanos = time.nanoseconds()
    val initialTimeMs = time.milliseconds()

    when(
      raftManager.handleRequest(
        any(classOf[RequestContext]),
        any(classOf[RequestHeader]),
        any(classOf[ApiMessage]),
        any(classOf[Long])
      )
    ).thenAnswer { _ =>
      time.sleep(localTimeDurationMs)
      new CompletableFuture[ApiMessage]()
    }

    // Local time should be updated when `ControllerApis.handle` returns
    val fetchRequestData = new FetchRequestData()
    val request = buildRequest(new FetchRequest(fetchRequestData, ApiKeys.FETCH.latestVersion))
    controllerApis = createControllerApis(None, new MockController.Builder().build())
    controllerApis.handle(request, RequestLocal.noCaching)


    verify(raftManager).handleRequest(
      ArgumentMatchers.eq(request.context),
      ArgumentMatchers.eq(request.header),
      ArgumentMatchers.eq(fetchRequestData),
      ArgumentMatchers.eq(initialTimeMs)
    )

    assertEquals(localTimeDurationMs, TimeUnit.MILLISECONDS.convert(
      request.apiLocalCompleteTimeNanos - initialTimeNanos,
      TimeUnit.NANOSECONDS
    ))
  }

  @Test
  def testUnauthorizedFetchSnapshot(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleFetchSnapshot(buildRequest(new FetchSnapshotRequest(new FetchSnapshotRequestData(), 0)))
    })
  }

  @Test
  def testFetchSnapshotSentToKRaft(): Unit = {
    when(
      raftManager.handleRequest(
        any(classOf[RequestContext]),
        any(classOf[RequestHeader]),
        any(classOf[ApiMessage]),
        any(classOf[Long])
      )
    ).thenReturn(
      new CompletableFuture[ApiMessage]()
    )

    controllerApis = createControllerApis(None, new MockController.Builder().build())
    controllerApis.handleFetchSnapshot(buildRequest(new FetchSnapshotRequest(new FetchSnapshotRequestData(), 0)))

    verify(raftManager).handleRequest(
      ArgumentMatchers.any(),
      ArgumentMatchers.any(),
      ArgumentMatchers.any(),
      ArgumentMatchers.any()
    )
  }

  @Test
  def testUnauthorizedVote(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleVote(buildRequest(new VoteRequest.Builder(new VoteRequestData()).build(0)))
    })
  }

  @Test
  def testHandleLegacyAlterConfigsErrors(): Unit = {
    val requestData = new AlterConfigsRequestData().setResources(
      util.Arrays.asList(
        new OldAlterConfigsResource().
          setResourceName("1").
          setResourceType(ConfigResource.Type.BROKER.id()).
          setConfigs(util.Arrays.asList(new OldAlterableConfig().
            setName(CleanerConfig.LOG_CLEANER_BACKOFF_MS_PROP).
            setValue("100000"))),
        new OldAlterConfigsResource().
          setResourceName("2").
          setResourceType(ConfigResource.Type.BROKER.id()).
          setConfigs(util.Arrays.asList(new OldAlterableConfig().
            setName(CleanerConfig.LOG_CLEANER_BACKOFF_MS_PROP).
            setValue("100000"))),
        new OldAlterConfigsResource().
          setResourceName("2").
          setResourceType(ConfigResource.Type.BROKER.id()).
          setConfigs(util.Arrays.asList(new OldAlterableConfig().
            setName(CleanerConfig.LOG_CLEANER_BACKOFF_MS_PROP).
            setValue("100000"))),
        new OldAlterConfigsResource().
          setResourceName("baz").
          setResourceType(123.toByte).
          setConfigs(util.Arrays.asList(new OldAlterableConfig().
            setName("foo").
            setValue("bar"))),
        new OldAlterConfigsResource().
          setResourceName("mirror").
          setResourceType(ConfigResource.Type.CLUSTER_MIRROR.id()).
          setConfigs(util.Arrays.asList(new OldAlterableConfig().
            setName("foo").
            setValue("bar"))),
        ))
    val request = buildRequest(new AlterConfigsRequest(requestData, 0))
    controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
    controllerApis.handleLegacyAlterConfigs(request)
    val capturedResponse: ArgumentCaptor[AbstractResponse] =
      ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(
      ArgumentMatchers.eq(request),
      capturedResponse.capture())
    assertNotNull(capturedResponse.getValue)
    val response = capturedResponse.getValue.asInstanceOf[AlterConfigsResponse]
    assertEquals(Set(
      new OldAlterConfigsResourceResponse().
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate resource.").
        setResourceName("2").
        setResourceType(ConfigResource.Type.BROKER.id()),
      new OldAlterConfigsResourceResponse().
        setErrorCode(UNSUPPORTED_VERSION.code()).
        setErrorMessage("Unknown resource type 123.").
        setResourceName("baz").
        setResourceType(123.toByte),
      new OldAlterConfigsResourceResponse().
        setErrorCode(UNSUPPORTED_VERSION.code()).
        setErrorMessage("Cluster mirror configs are not supported yet.").
        setResourceName("mirror").
        setResourceType(ConfigResource.Type.CLUSTER_MIRROR.id()),
      new OldAlterConfigsResourceResponse().
        setErrorCode(CLUSTER_AUTHORIZATION_FAILED.code()).
        setErrorMessage("Cluster authorization failed.").
        setResourceName("1").
        setResourceType(ConfigResource.Type.BROKER.id())),
      response.data().responses().asScala.toSet)
  }

  @Test
  def testUnauthorizedBeginQuorumEpoch(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleBeginQuorumEpoch(buildRequest(new BeginQuorumEpochRequest.Builder(
        new BeginQuorumEpochRequestData()).build(0)))
    })
  }

  @Test
  def testUnauthorizedEndQuorumEpoch(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleEndQuorumEpoch(buildRequest(new EndQuorumEpochRequest.Builder(
        new EndQuorumEpochRequestData()).build(0)))
    })
  }

  @Test
  def testUnauthorizedDescribeQuorum(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleDescribeQuorum(buildRequest(new DescribeQuorumRequest.Builder(
        new DescribeQuorumRequestData()).build(0)))
    })
  }

  @Test
  def testUnauthorizedHandleAlterPartitionRequest(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleAlterPartitionRequest(buildRequest(new AlterPartitionRequest.Builder(
        new AlterPartitionRequestData(), ApiKeys.ALTER_PARTITION.requestHeaderVersion(ApiKeys.ALTER_PARTITION.latestVersion)).build(ApiKeys.ALTER_PARTITION.latestVersion)))
    })
  }

  @Test
  def testUnauthorizedHandleConfirmPartitionDrain(): Unit = {
    val exception = assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleConfirmPartitionDrain(buildRequest(new ConfirmPartitionDrainRequest.Builder(
        new ConfirmPartitionDrainRequestData()).build(0)))
    })
    assertTrue(exception.getMessage.contains("needs CLUSTER_ACTION permission"), exception.getMessage)
  }

  @Test
  def testUnauthorizedConfirmPartitionDrainDoesNotReachTheController(): Unit = {
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), controller)
    val requestData = new ConfirmPartitionDrainRequestData().setBrokerId(3).setBrokerEpoch(77L)
    requestData.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(Uuid.randomUuid()).setPartitions(
      util.List.of(new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(4))))
    val request = buildRequest(new ConfirmPartitionDrainRequest.Builder(requestData).build(0))

    // Through handle(), the authorization failure becomes the top level error of the response.
    controllerApis.handle(request, RequestLocal.noCaching)

    val capturedResponse: ArgumentCaptor[AbstractResponse] = ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(ArgumentMatchers.eq(request), capturedResponse.capture())
    val response = capturedResponse.getValue.asInstanceOf[ConfirmPartitionDrainResponse]
    assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED.code(), response.data.errorCode())
    assertTrue(response.data.topics().isEmpty)
    verify(controller, never()).confirmPartitionDrain(any(), any())
  }

  @Test
  def testConfirmPartitionDrainIsAuthorizedByClusterAction(): Unit = {
    val authorizer = mock(classOf[Authorizer])
    val clusterAction = new Action(AclOperation.CLUSTER_ACTION,
      new ResourcePattern(ResourceType.CLUSTER, Resource.CLUSTER_NAME, PatternType.LITERAL), 1, true, true)
    // Only CLUSTER_ACTION on the cluster is allowed: any other check, such as one on a topic, is denied.
    when(authorizer.authorize(any[RequestContext], any[util.List[Action]])).thenAnswer { invocation =>
      val actions = invocation.getArgument[util.List[Action]](1).asScala
      new util.ArrayList[AuthorizationResult](actions.map { action =>
        if (action == clusterAction) AuthorizationResult.ALLOWED else AuthorizationResult.DENIED
      }.asJava)
    }
    val controller = mock(classOf[Controller])
    when(controller.confirmPartitionDrain(any(), any()))
      .thenReturn(CompletableFuture.completedFuture(new ConfirmPartitionDrainResponseData()))
    controllerApis = createControllerApis(Some(Plugin.wrapInstance(authorizer, null, "authorizer.class.name")), controller)

    val requestData = new ConfirmPartitionDrainRequestData().setBrokerId(3).setBrokerEpoch(77L)
    requestData.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(Uuid.randomUuid()).setPartitions(
      util.List.of(new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(4))))
    val response = handleRequest[ConfirmPartitionDrainResponse](
      new ConfirmPartitionDrainRequest.Builder(requestData).build(0), controllerApis)

    assertEquals(Errors.NONE.code(), response.data.errorCode())
    verify(controller).confirmPartitionDrain(any(), ArgumentMatchers.eq(requestData))
    verify(authorizer).authorize(any[RequestContext], ArgumentMatchers.eq(singletonList(clusterAction)))
  }

  @Test
  def testConfirmPartitionDrainIsPassedToTheControllerAndAnswered(): Unit = {
    val topicId = Uuid.randomUuid()
    val requestData = new ConfirmPartitionDrainRequestData().setBrokerId(3).setBrokerEpoch(77L)
    requestData.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(topicId).setPartitions(
      util.List.of(new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(4).setLeaderEpoch(5)
        .setPartitionEpoch(9).setMetadataOffset(1000L))))
    val reply = new ConfirmPartitionDrainResponseData()
    reply.topics().add(new ConfirmPartitionDrainResponseData.TopicData().setTopicId(topicId).setPartitions(
      util.List.of(new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(4)
        .setErrorCode(Errors.INVALID_UPDATE_VERSION.code()))))
    val controller = mock(classOf[Controller])
    when(controller.confirmPartitionDrain(any(), ArgumentMatchers.eq(requestData)))
      .thenReturn(CompletableFuture.completedFuture(reply))
    controllerApis = createControllerApis(None, controller)

    val request = buildRequest(new ConfirmPartitionDrainRequest.Builder(requestData).build(0))
    // Going through handle() also covers the dispatch on the API key.
    controllerApis.handle(request, RequestLocal.noCaching)

    val capturedResponse: ArgumentCaptor[AbstractResponse] = ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(ArgumentMatchers.eq(request), capturedResponse.capture())
    val response = capturedResponse.getValue.asInstanceOf[ConfirmPartitionDrainResponse]
    assertEquals(Errors.NONE.code(), response.data.errorCode())
    assertEquals(topicId, response.data.topics().get(0).topicId())
    assertEquals(Errors.INVALID_UPDATE_VERSION.code(), response.data.topics().get(0).partitions().get(0).errorCode())
    assertEquals(util.Map.of[Errors, Integer](Errors.NONE, 1, Errors.INVALID_UPDATE_VERSION, 1), response.errorCounts())
  }

  @Test
  def testConfirmPartitionDrainPassesConfirmationsAndFinalOffsetsToTheController(): Unit = {
    val fencedTopicId = Uuid.randomUuid()
    val sealedTopicId = Uuid.randomUuid()
    val requestData = new ConfirmPartitionDrainRequestData().setBrokerId(3).setBrokerEpoch(77L)
    // A confirmation that a fenced partition is safe to remove carries no log end offset.
    requestData.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(fencedTopicId).setPartitions(
      util.List.of(new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(2).setLeaderEpoch(1)
        .setPartitionEpoch(3).setMetadataOffset(500L))))
    // The leader of a sealed partition reports where its log ends, which may be offset 0.
    requestData.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(sealedTopicId).setPartitions(
      util.List.of(
        new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(7).setLeaderEpoch(5)
          .setPartitionEpoch(9).setMetadataOffset(1000L).setLogEndOffset(123456789012L),
        new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(8).setLeaderEpoch(6)
          .setPartitionEpoch(10).setMetadataOffset(1001L).setLogEndOffset(0L))))

    val reply = new ConfirmPartitionDrainResponseData()
    reply.topics().add(new ConfirmPartitionDrainResponseData.TopicData().setTopicId(fencedTopicId).setPartitions(
      util.List.of(new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(2))))
    reply.topics().add(new ConfirmPartitionDrainResponseData.TopicData().setTopicId(sealedTopicId).setPartitions(
      util.List.of(
        new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(7),
        new ConfirmPartitionDrainResponseData.PartitionData().setPartitionIndex(8)
          .setErrorCode(Errors.INVALID_REQUEST.code()))))
    val controller = mock(classOf[Controller])
    val contextCaptor: ArgumentCaptor[ControllerRequestContext] = ArgumentCaptor.forClass(classOf[ControllerRequestContext])
    val requestCaptor: ArgumentCaptor[ConfirmPartitionDrainRequestData] =
      ArgumentCaptor.forClass(classOf[ConfirmPartitionDrainRequestData])
    when(controller.confirmPartitionDrain(contextCaptor.capture(), requestCaptor.capture()))
      .thenReturn(CompletableFuture.completedFuture(reply))
    controllerApis = createControllerApis(None, controller)

    val response = handleRequest[ConfirmPartitionDrainResponse](
      new ConfirmPartitionDrainRequest.Builder(requestData).build(0), controllerApis)

    val received = requestCaptor.getValue
    assertEquals(requestData, received)
    assertEquals(3, received.brokerId())
    assertEquals(77L, received.brokerEpoch())
    assertEquals(-1L, received.topics().get(0).partitions().get(0).logEndOffset())
    assertEquals(123456789012L, received.topics().get(1).partitions().get(0).logEndOffset())
    assertEquals(0L, received.topics().get(1).partitions().get(1).logEndOffset())
    assertEquals(KafkaPrincipal.ANONYMOUS, contextCaptor.getValue.principal())
    assertEquals(ApiKeys.CONFIRM_PARTITION_DRAIN.id, contextCaptor.getValue.requestHeader().requestApiKey())

    assertEquals(Errors.NONE.code(), response.data.errorCode())
    assertEquals(0, response.throttleTimeMs())
    assertEquals(reply.topics(), response.data.topics())
    assertEquals(util.Map.of[Errors, Integer](Errors.NONE, 3, Errors.INVALID_REQUEST, 1), response.errorCounts())
  }

  @Test
  def testEmptyConfirmPartitionDrainIsPassedToTheController(): Unit = {
    val requestData = new ConfirmPartitionDrainRequestData().setBrokerId(3).setBrokerEpoch(77L)
    val controller = mock(classOf[Controller])
    when(controller.confirmPartitionDrain(any(), ArgumentMatchers.eq(requestData)))
      .thenReturn(CompletableFuture.completedFuture(new ConfirmPartitionDrainResponseData()))
    controllerApis = createControllerApis(None, controller)

    val response = handleRequest[ConfirmPartitionDrainResponse](
      new ConfirmPartitionDrainRequest.Builder(requestData).build(0), controllerApis)

    assertEquals(Errors.NONE.code(), response.data.errorCode())
    assertTrue(response.data.topics().isEmpty)
  }

  @Test
  def testConfirmPartitionDrainFailureIsReportedForTheWholeRequest(): Unit = {
    val controller = mock(classOf[Controller])
    val failure = new CompletableFuture[ConfirmPartitionDrainResponseData]()
    failure.completeExceptionally(new StaleBrokerEpochException("Expected broker epoch 78, but got broker epoch 77"))
    when(controller.confirmPartitionDrain(any(), any())).thenReturn(failure)
    controllerApis = createControllerApis(None, controller)

    val requestData = new ConfirmPartitionDrainRequestData().setBrokerId(3).setBrokerEpoch(77L)
    requestData.topics().add(new ConfirmPartitionDrainRequestData.TopicData().setTopicId(Uuid.randomUuid()).setPartitions(
      util.List.of(new ConfirmPartitionDrainRequestData.PartitionData().setPartitionIndex(4))))
    val request = buildRequest(new ConfirmPartitionDrainRequest.Builder(requestData).build(0))
    controllerApis.handle(request, RequestLocal.noCaching)

    val capturedResponse: ArgumentCaptor[AbstractResponse] = ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(ArgumentMatchers.eq(request), capturedResponse.capture())
    val response = capturedResponse.getValue.asInstanceOf[ConfirmPartitionDrainResponse]
    assertEquals(Errors.STALE_BROKER_EPOCH.code(), response.data.errorCode())
    assertTrue(response.data.topics().isEmpty)
  }

  @Test
  def testConfirmPartitionDrainNotControllerIsReportedForTheWholeRequest(): Unit = {
    val controller = mock(classOf[Controller])
    when(controller.confirmPartitionDrain(any(), any())).thenReturn(
      CompletableFuture.failedFuture[ConfirmPartitionDrainResponseData](new NotControllerException("Controller has moved")))
    controllerApis = createControllerApis(None, controller)

    val response = handleRequest[ConfirmPartitionDrainResponse](
      new ConfirmPartitionDrainRequest.Builder(new ConfirmPartitionDrainRequestData().setBrokerId(3)).build(0),
      controllerApis)

    assertEquals(Errors.NOT_CONTROLLER.code(), response.data.errorCode())
  }

  @Test
  def testUnauthorizedHandleBrokerHeartBeatRequest(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleBrokerHeartBeatRequest(buildRequest(new BrokerHeartbeatRequest.Builder(
        new BrokerHeartbeatRequestData()).build(0)))
    })
  }

  @Test
  def testUnauthorizedHandleUnregisterBroker(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleUnregisterBroker(buildRequest(new UnregisterBrokerRequest.Builder(
        new UnregisterBrokerRequestData()).build(0)))
    })
  }

  @Test
  def testUnauthorizedHandleUnregisterController(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleUnregisterController(buildRequest(new UnregisterControllerRequest.Builder(
        new UnregisterControllerRequestData()).build(0)))
    })
  }

  @Test
  def testClose(): Unit = {
    controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), mock(classOf[Controller]))
    controllerApis.close()
    assertTrue(controllerApis.isClosed)
  }

  @Test
  def testUnauthorizedBrokerRegistration(): Unit = {
    val brokerRegistrationRequest = new BrokerRegistrationRequest.Builder(
      new BrokerRegistrationRequestData()
        .setBrokerId(nodeId)
        .setRack(brokerRack)
    ).build()

    val request = buildRequest(brokerRegistrationRequest)
    val capturedResponse: ArgumentCaptor[AbstractResponse] = ArgumentCaptor.forClass(classOf[AbstractResponse])

    controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), mock(classOf[Controller]))
    controllerApis.handle(request, RequestLocal.withThreadConfinedCaching)
    verify(requestChannel).sendResponse(
      ArgumentMatchers.eq(request),
      capturedResponse.capture())

    assertNotNull(capturedResponse.getValue)

    val brokerRegistrationResponse = capturedResponse.getValue.asInstanceOf[BrokerRegistrationResponse]
    assertEquals(Map(CLUSTER_AUTHORIZATION_FAILED -> 1),
      brokerRegistrationResponse.errorCounts().asScala)
  }

  @Test
  def testUnauthorizedHandleAlterClientQuotas(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleAlterClientQuotas(buildRequest(new AlterClientQuotasRequest(
        new AlterClientQuotasRequestData(), 0)))
    })
  }

  @Test
  def testUnauthorizedHandleIncrementalAlterConfigs(): Unit = {
    val requestData = new IncrementalAlterConfigsRequestData().setResources(
      new AlterConfigsResourceCollection(
        util.Arrays.asList(new AlterConfigsResource().
          setResourceName("1").
          setResourceType(ConfigResource.Type.BROKER.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName(CleanerConfig.LOG_CLEANER_BACKOFF_MS_PROP).
            setValue("100000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("foo").
          setResourceType(ConfigResource.Type.TOPIC.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName(TopicConfig.FLUSH_MS_CONFIG).
            setValue("1000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("sub").
          setResourceType(ConfigResource.Type.CLIENT_METRICS.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("interval.ms").
            setValue("100000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("group-foo").
          setResourceType(ConfigResource.Type.GROUP.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("consumer.session.timeout.ms").
            setValue("50000").
            setConfigOperation(AlterConfigOp.OpType.SET.id()))))
        )))
    val request = buildRequest(new IncrementalAlterConfigsRequest.Builder(requestData).build(0))
    controllerApis = createControllerApis(Some(createDenyAllAuthorizer()),
      new MockController.Builder().build())
    controllerApis.handleIncrementalAlterConfigs(request)
    val capturedResponse: ArgumentCaptor[AbstractResponse] =
      ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(
      ArgumentMatchers.eq(request),
      capturedResponse.capture())
    assertNotNull(capturedResponse.getValue)
    val response = capturedResponse.getValue.asInstanceOf[IncrementalAlterConfigsResponse]
    assertEquals(Set(new AlterConfigsResourceResponse().
      setErrorCode(CLUSTER_AUTHORIZATION_FAILED.code()).
      setErrorMessage(CLUSTER_AUTHORIZATION_FAILED.message()).
      setResourceName("1").
      setResourceType(ConfigResource.Type.BROKER.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code()).
        setErrorMessage(TOPIC_AUTHORIZATION_FAILED.message()).
        setResourceName("foo").
        setResourceType(ConfigResource.Type.TOPIC.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(CLUSTER_AUTHORIZATION_FAILED.code()).
        setErrorMessage(CLUSTER_AUTHORIZATION_FAILED.message()).
        setResourceName("sub").
        setResourceType(ConfigResource.Type.CLIENT_METRICS.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(GROUP_AUTHORIZATION_FAILED.code()).
        setErrorMessage(GROUP_AUTHORIZATION_FAILED.message()).
        setResourceName("group-foo").
        setResourceType(ConfigResource.Type.GROUP.id())),
      response.data().responses().asScala.toSet)
  }

  @ParameterizedTest
  @ValueSource(ints = Array(-1, 4, 127))
  def testInvalidIncrementalAlterConfigsOperation(invalidOperation: Int): Unit = {
    val invalidResource = new ConfigResource(ConfigResource.Type.TOPIC, "invalid")
    val validResource = new ConfigResource(ConfigResource.Type.TOPIC, "valid")
    val requestData = new IncrementalAlterConfigsRequestData().setResources(
      new AlterConfigsResourceCollection(util.Arrays.asList(
        new AlterConfigsResource().
          setResourceName(invalidResource.name()).
          setResourceType(invalidResource.`type`().id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(
            new AlterableConfig().
              setName(TopicConfig.FLUSH_MS_CONFIG).
              setValue("1000").
              setConfigOperation(AlterConfigOp.OpType.SET.id()),
            new AlterableConfig().
              setName(TopicConfig.RETENTION_MS_CONFIG).
              setValue("2000").
              setConfigOperation(invalidOperation.toByte),
            new AlterableConfig().
              setName(TopicConfig.RETENTION_MS_CONFIG).
              setValue("3000").
              setConfigOperation(AlterConfigOp.OpType.SET.id()),
            new AlterableConfig().
              setName(TopicConfig.FLUSH_MS_CONFIG).
              setValue("4000").
              setConfigOperation(126.toByte)))),
        new AlterConfigsResource().
          setResourceName(validResource.name()).
          setResourceType(validResource.`type`().id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName(TopicConfig.FLUSH_MS_CONFIG).
            setValue("1000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))))))
    requestData.resources().add(requestData.resources().asScala.last.duplicate().setResourceName(invalidResource.name()))
    val request = buildRequest(new IncrementalAlterConfigsRequest.Builder(requestData).build(0))
    val controller = spy(new MockController.Builder().build())
    controllerApis = createControllerApis(None, controller)
    controllerApis.handleIncrementalAlterConfigs(request).get()

    val capturedChanges = ArgumentCaptor.forClass(
      classOf[util.Map[ConfigResource, util.Map[String, util.Map.Entry[AlterConfigOp.OpType, String]]]])
    verify(controller).incrementalAlterConfigs(any(classOf[ControllerRequestContext]),
      capturedChanges.capture(), ArgumentMatchers.eq(false), ArgumentMatchers.eq(false))
    assertEquals(Set(validResource), capturedChanges.getValue.keySet().asScala.toSet)
    assertEquals(Map(TopicConfig.FLUSH_MS_CONFIG ->
      new util.AbstractMap.SimpleEntry[AlterConfigOp.OpType, String](AlterConfigOp.OpType.SET, "1000")),
      capturedChanges.getValue.get(validResource).asScala.toMap)

    val capturedResponse = ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(ArgumentMatchers.eq(request), capturedResponse.capture())
    val response = capturedResponse.getValue.asInstanceOf[IncrementalAlterConfigsResponse]
    assertEquals(2, response.data().responses().size())
    assertEquals(Set(
      new AlterConfigsResourceResponse().
        setResourceName(invalidResource.name()).
        setResourceType(invalidResource.`type`().id()).
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage(s"Unknown operation type $invalidOperation"),
      new AlterConfigsResourceResponse().
        setResourceName(validResource.name()).
        setResourceType(validResource.`type`().id()).
        setErrorCode(NONE.code()).
        setErrorMessage(null)),
      response.data().responses().asScala.toSet)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testInvalidIncrementalAlterConfigsResources(denyAllAuthorizer: Boolean): Unit = {
    val requestData = new IncrementalAlterConfigsRequestData().setResources(
      new AlterConfigsResourceCollection(util.Arrays.asList(
        new AlterConfigsResource().
          setResourceName("1").
          setResourceType(ConfigResource.Type.BROKER_LOGGER.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("kafka.server.ControllerApisTest").
            setValue("DEBUG").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("3").
          setResourceType(ConfigResource.Type.BROKER.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName(CleanerConfig.LOG_CLEANER_BACKOFF_MS_PROP).
            setValue("100000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("3").
          setResourceType(ConfigResource.Type.BROKER.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName(CleanerConfig.LOG_CLEANER_BACKOFF_MS_PROP).
            setValue("100000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("foo").
          setResourceType(124.toByte).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("foo").
            setValue("bar").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("mirror").
          setResourceType(ConfigResource.Type.CLUSTER_MIRROR.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("foo").
            setValue("bar").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("sub").
          setResourceType(ConfigResource.Type.CLIENT_METRICS.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("interval.ms").
            setValue("1").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("sub1").
          setResourceType(ConfigResource.Type.CLIENT_METRICS.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("interval.ms").
            setValue("1").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("sub1").
          setResourceType(ConfigResource.Type.CLIENT_METRICS.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("interval.ms").
            setValue("1").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("group-foo").
          setResourceType(ConfigResource.Type.GROUP.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("consumer.session.timeout.ms").
            setValue("50000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("group-foo1").
          setResourceType(ConfigResource.Type.GROUP.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("consumer.session.timeout.ms").
            setValue("50000").
            setConfigOperation(AlterConfigOp.OpType.SET.id())))),
        new AlterConfigsResource().
          setResourceName("group-foo1").
          setResourceType(ConfigResource.Type.GROUP.id()).
          setConfigs(new AlterableConfigCollection(util.Arrays.asList(new AlterableConfig().
            setName("consumer.session.timeout.ms").
            setValue("50000").
            setConfigOperation(AlterConfigOp.OpType.SET.id()))))
        )))
    val request = buildRequest(new IncrementalAlterConfigsRequest.Builder(requestData).build(0))
    val authorizer = if (denyAllAuthorizer) {
      Some(createDenyAllAuthorizer())
    } else {
      None
    }
    controllerApis = createControllerApis(authorizer, new MockController.Builder().build())
    controllerApis.handleIncrementalAlterConfigs(request)
    val capturedResponse: ArgumentCaptor[AbstractResponse] =
      ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(
      ArgumentMatchers.eq(request),
      capturedResponse.capture())
    assertNotNull(capturedResponse.getValue)
    val response = capturedResponse.getValue.asInstanceOf[IncrementalAlterConfigsResponse]
    assertEquals(Set(
      new AlterConfigsResourceResponse().
        setErrorCode(if (denyAllAuthorizer) CLUSTER_AUTHORIZATION_FAILED.code() else NONE.code()).
        setErrorMessage(if (denyAllAuthorizer) CLUSTER_AUTHORIZATION_FAILED.message() else null).
        setResourceName("1").
        setResourceType(ConfigResource.Type.BROKER_LOGGER.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate resource.").
        setResourceName("3").
        setResourceType(ConfigResource.Type.BROKER.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(UNSUPPORTED_VERSION.code()).
        setErrorMessage("Unknown resource type 124.").
        setResourceName("foo").
        setResourceType(124.toByte),
      new AlterConfigsResourceResponse().
        setErrorCode(UNSUPPORTED_VERSION.code()).
        setErrorMessage("Cluster mirror configs are not supported yet.").
        setResourceName("mirror").
        setResourceType(ConfigResource.Type.CLUSTER_MIRROR.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(if (denyAllAuthorizer) CLUSTER_AUTHORIZATION_FAILED.code() else NONE.code()).
        setErrorMessage(if (denyAllAuthorizer) CLUSTER_AUTHORIZATION_FAILED.message() else null).
        setResourceName("sub").
        setResourceType(ConfigResource.Type.CLIENT_METRICS.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate resource.").
        setResourceName("sub1").
        setResourceType(ConfigResource.Type.CLIENT_METRICS.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(if (denyAllAuthorizer) GROUP_AUTHORIZATION_FAILED.code() else NONE.code()).
        setErrorMessage(if (denyAllAuthorizer) GROUP_AUTHORIZATION_FAILED.message() else null).
        setResourceName("group-foo").
        setResourceType(ConfigResource.Type.GROUP.id()),
      new AlterConfigsResourceResponse().
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate resource.").
        setResourceName("group-foo1").
        setResourceType(ConfigResource.Type.GROUP.id())),
      response.data().responses().asScala.toSet)
  }

  @Test
  def testUnauthorizedHandleAlterPartitionReassignments(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleAlterPartitionReassignments(buildRequest(new AlterPartitionReassignmentsRequest.Builder(
        new AlterPartitionReassignmentsRequestData()).build()))
    })
  }

  @Test
  def testUnauthorizedHandleAllocateProducerIds(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleAllocateProducerIdsRequest(buildRequest(new AllocateProducerIdsRequest.Builder(
        new AllocateProducerIdsRequestData(), ApiKeys.ALLOCATE_PRODUCER_IDS.requestHeaderVersion(ApiKeys.ALLOCATE_PRODUCER_IDS.latestVersion)).build()))
    })
  }

  @Test
  def testUnauthorizedHandleListPartitionReassignments(): Unit = {
    assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleListPartitionReassignments(buildRequest(new ListPartitionReassignmentsRequest.Builder(
        new ListPartitionReassignmentsRequestData()).build()))
    })
  }

  @Test
  def testCreateTopics(): Unit = {
    val controller = new MockController.Builder().build()
    controllerApis = createControllerApis(None, controller)
    val request = new CreateTopicsRequestData().setTopics(new CreatableTopicCollection(
      util.Arrays.asList(new CreatableTopic().setName("foo").setNumPartitions(1).setReplicationFactor(3),
        new CreatableTopic().setName("foo").setNumPartitions(2).setReplicationFactor(3),
        new CreatableTopic().setName("bar").setNumPartitions(2).setReplicationFactor(3),
        new CreatableTopic().setName("bar").setNumPartitions(2).setReplicationFactor(3),
        new CreatableTopic().setName("bar").setNumPartitions(2).setReplicationFactor(3),
        new CreatableTopic().setName("baz").setNumPartitions(2).setReplicationFactor(3),
        new CreatableTopic().setName("indescribable").setNumPartitions(2).setReplicationFactor(3),
        new CreatableTopic().setName("quux").setNumPartitions(2).setReplicationFactor(3),
        new CreatableTopic().setName(Topic.CLUSTER_METADATA_TOPIC_NAME).setNumPartitions(2).setReplicationFactor(3),
      )))
    val expectedResponse = Set(new CreatableTopicResult().setName("foo").
      setErrorCode(INVALID_REQUEST.code()).
      setErrorMessage("Duplicate topic name."),
      new CreatableTopicResult().setName("bar").
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate topic name."),
      new CreatableTopicResult().setName("baz").
        setErrorCode(NONE.code()).
        setTopicId(new Uuid(0L, 1L)).
        setNumPartitions(2).
        setReplicationFactor(3).
        setTopicConfigErrorCode(NONE.code()),
      new CreatableTopicResult().setName("indescribable").
        setErrorCode(NONE.code()).
        setTopicId(new Uuid(0L, 2L)).
        setTopicConfigErrorCode(TOPIC_AUTHORIZATION_FAILED.code()),
      new CreatableTopicResult().setName("quux").
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code()).
        setErrorMessage("Authorization failed."),
      new CreatableTopicResult().setName(Topic.CLUSTER_METADATA_TOPIC_NAME).
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage(s"Creation of internal topic ${Topic.CLUSTER_METADATA_TOPIC_NAME} is prohibited."))
    assertEquals(expectedResponse, controllerApis.createTopics(ANONYMOUS_CONTEXT, request,
      hasClusterAuth = false,
      _ => util.Set.of("baz", "indescribable"),
      _ => util.Set.of("baz"),
      forwarded = false).get().topics().asScala.toSet)
  }

  @ParameterizedTest(name = "testCreateTopicsMutationQuota with throttle: {0}")
  @ValueSource(booleans = Array(true, false))
  def testCreateTopicsMutationQuota(throttle: Boolean): Unit = {
    val controller = new MockController.Builder().build()
    controllerApis = createControllerApis(None, controller, new Properties(), throttle)
    val topicName = "foo"
    val requestData = new CreateTopicsRequestData().setTopics(new CreatableTopicCollection(
      util.Collections.singletonList(new CreatableTopic().setName(topicName).setNumPartitions(1).setReplicationFactor(1))))
    val request = new CreateTopicsRequest.Builder(requestData).build()
    val expectedResponseDataUnthrottled = Set(new CreatableTopicResult().setName(topicName).
      setErrorCode(NONE.code()).
      setTopicId(new Uuid(0L, 1L)).
      setNumPartitions(1).
      setReplicationFactor(1).
      setTopicConfigErrorCode(NONE.code()))
    val expectedResponseDataThrottled = Set(new CreatableTopicResult().setName(topicName).
      setErrorCode(THROTTLING_QUOTA_EXCEEDED.code()).
      setErrorMessage(THROTTLING_QUOTA_EXCEEDED.message()))
    val response = handleRequest[CreateTopicsResponse](request, controllerApis)
    if (throttle) {
      assertEquals(expectedResponseDataThrottled, response.data.topics().asScala.toSet)
      assertEquals(MockControllerMutationQuota.throttleTimeMs, response.throttleTimeMs())
    } else {
      assertEquals(expectedResponseDataUnthrottled, response.data.topics().asScala.toSet)
      assertEquals(0, response.throttleTimeMs())
    }
  }

  @Test
  def testDeleteTopicsByName(): Unit = {
    val fooId = Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q")
    val controller = new MockController.Builder().newInitialTopic("foo", fooId).build()
    controllerApis = createControllerApis(None, controller)
    val request = new DeleteTopicsRequestData().setTopicNames(
      util.Arrays.asList("foo", "bar", "quux", "quux"))
    val expectedResponse = Set(new DeletableTopicResult().setName("quux").
      setErrorCode(INVALID_REQUEST.code()).
      setErrorMessage("Duplicate topic name."),
      new DeletableTopicResult().setName("bar").
        setErrorCode(UNKNOWN_TOPIC_OR_PARTITION.code()).
        setErrorMessage("This server does not host this topic-partition."),
      new DeletableTopicResult().setName("foo").setTopicId(fooId))
    assertEquals(expectedResponse, controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
      ApiKeys.DELETE_TOPICS.latestVersion().toInt,
      hasClusterAuth = true,
      _ => util.Set.of[String](),
      _ => util.Set.of[String]()).get().asScala.toSet)
  }

  @Test
  def testDeleteTopicsById(): Unit = {
    val fooId = Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q")
    val barId = Uuid.fromString("VlFu5c51ToiNx64wtwkhQw")
    val quuxId = Uuid.fromString("ObXkLhL_S5W62FAE67U3MQ")
    val controller = new MockController.Builder().newInitialTopic("foo", fooId).build()
    controllerApis = createControllerApis(None, controller)
    val request = new DeleteTopicsRequestData()
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(fooId))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(barId))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(quuxId))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(quuxId))
    val response = Set(new DeletableTopicResult().setName(null).setTopicId(quuxId).
      setErrorCode(INVALID_REQUEST.code()).
      setErrorMessage("Duplicate topic id."),
      new DeletableTopicResult().setName(null).setTopicId(barId).
        setErrorCode(UNKNOWN_TOPIC_ID.code()).
        setErrorMessage("This server does not host this topic ID."),
      new DeletableTopicResult().setName("foo").setTopicId(fooId))
    assertEquals(response, controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
      ApiKeys.DELETE_TOPICS.latestVersion().toInt,
      hasClusterAuth = true,
      _ => util.Set.of[String](),
      _ => util.Set.of[String]()).get().asScala.toSet)
  }

  @Test
  def testInvalidDeleteTopicsRequest(): Unit = {
    val fooId = Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q")
    val barId = Uuid.fromString("VlFu5c51ToiNx64wtwkhQw")
    val bazId = Uuid.fromString("YOS4oQ3UT9eSAZahN1ysSA")
    val controller = new MockController.Builder().
      newInitialTopic("foo", fooId).
      newInitialTopic("bar", barId).build()
    controllerApis = createControllerApis(None, controller)
    val request = new DeleteTopicsRequestData()
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName("foo").setTopicId(fooId))
    request.topics().add(new DeleteTopicState().setName("bar").setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(barId))
    request.topics().add(new DeleteTopicState().setName("quux").setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName("quux").setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName("quux").setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(bazId))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(bazId))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(bazId))
    val response = Set(new DeletableTopicResult().setName(null).setTopicId(ZERO_UUID).
      setErrorCode(INVALID_REQUEST.code()).
      setErrorMessage("Neither topic name nor id were specified."),
      new DeletableTopicResult().setName("foo").setTopicId(fooId).
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("You may not specify both topic name and topic id."),
      new DeletableTopicResult().setName("bar").setTopicId(barId).
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("The provided topic name maps to an ID that was already supplied."),
      new DeletableTopicResult().setName("quux").setTopicId(ZERO_UUID).
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate topic name."),
      new DeletableTopicResult().setName(null).setTopicId(bazId).
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate topic id."))
    assertEquals(response, controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
      ApiKeys.DELETE_TOPICS.latestVersion().toInt,
      hasClusterAuth = false,
      names => names.asScala.toSet.asJava,
      names => names.asScala.toSet.asJava).get().asScala.toSet)
  }

  @Test
  def testNotAuthorizedToDeleteWithTopicExisting(): Unit = {
    val fooId = Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q")
    val barId = Uuid.fromString("VlFu5c51ToiNx64wtwkhQw")
    val bazId = Uuid.fromString("hr4TVh3YQiu3p16Awkka6w")
    val quuxId = Uuid.fromString("5URoQzW_RJiERVZXJgUVLg")
    val controller = new MockController.Builder().
      newInitialTopic("foo", fooId).
      newInitialTopic("bar", barId).
      newInitialTopic("baz", bazId).
      newInitialTopic("quux", quuxId).build()
    controllerApis = createControllerApis(None, controller)
    val request = new DeleteTopicsRequestData()
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(fooId))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(barId))
    request.topics().add(new DeleteTopicState().setName("baz").setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName("quux").setTopicId(ZERO_UUID))
    val response = Set(new DeletableTopicResult().setName(null).setTopicId(barId).
      setErrorCode(TOPIC_AUTHORIZATION_FAILED.code).
      setErrorMessage(TOPIC_AUTHORIZATION_FAILED.message),
      new DeletableTopicResult().setName("quux").setTopicId(ZERO_UUID).
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code).
        setErrorMessage(TOPIC_AUTHORIZATION_FAILED.message),
      new DeletableTopicResult().setName("baz").setTopicId(ZERO_UUID).
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code).
        setErrorMessage(TOPIC_AUTHORIZATION_FAILED.message),
      new DeletableTopicResult().setName("foo").setTopicId(fooId).
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code).
        setErrorMessage(TOPIC_AUTHORIZATION_FAILED.message))
    assertEquals(response, controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
      ApiKeys.DELETE_TOPICS.latestVersion().toInt,
      hasClusterAuth = false,
      _ => util.Set.of("foo", "baz"),
      _ => util.Set.of[String]()).get().asScala.toSet)
  }

  @Test
  def testNotAuthorizedToDeleteWithTopicNotExisting(): Unit = {
    val barId = Uuid.fromString("VlFu5c51ToiNx64wtwkhQw")
    val controller = new MockController.Builder().build()
    controllerApis = createControllerApis(None, controller)
    val request = new DeleteTopicsRequestData()
    request.topics().add(new DeleteTopicState().setName("foo").setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName("bar").setTopicId(ZERO_UUID))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(barId))
    val expectedResponse = Set(new DeletableTopicResult().setName("foo").
      setErrorCode(UNKNOWN_TOPIC_OR_PARTITION.code).
      setErrorMessage(UNKNOWN_TOPIC_OR_PARTITION.message),
      new DeletableTopicResult().setName("bar").
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code).
        setErrorMessage(TOPIC_AUTHORIZATION_FAILED.message),
      new DeletableTopicResult().setName(null).setTopicId(barId).
        setErrorCode(UNKNOWN_TOPIC_ID.code).
        setErrorMessage(UNKNOWN_TOPIC_ID.message))
    assertEquals(expectedResponse, controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
      ApiKeys.DELETE_TOPICS.latestVersion().toInt,
      hasClusterAuth = false,
      _ => util.Set.of("foo"),
      _ => util.Set.of[String]()).get().asScala.toSet)
  }

  @Test
  def testNotControllerErrorPreventsDeletingTopics(): Unit = {
    val fooId = Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q")
    val barId = Uuid.fromString("VlFu5c51ToiNx64wtwkhQw")
    val controller = new MockController.Builder().
      newInitialTopic("foo", fooId).build()
    controller.setActive(false)
    controllerApis = createControllerApis(None, controller)
    val request = new DeleteTopicsRequestData()
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(fooId))
    request.topics().add(new DeleteTopicState().setName(null).setTopicId(barId))
    assertEquals(classOf[NotControllerException], assertThrows(
      classOf[ExecutionException], () => controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
        ApiKeys.DELETE_TOPICS.latestVersion().toInt,
        hasClusterAuth = false,
        _ => util.Set.of("foo", "bar"),
        _ => util.Set.of("foo", "bar")).get()).getCause.getClass)
  }

  @Test
  def testDeleteTopicsDisabled(): Unit = {
    val fooId = Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q")
    val controller = new MockController.Builder().
      newInitialTopic("foo", fooId).build()
    val props = new Properties()
    props.put(ServerConfigs.DELETE_TOPIC_ENABLE_CONFIG, "false")
    controllerApis = createControllerApis(None, controller, props)
    val request = new DeleteTopicsRequestData()
    request.topics().add(new DeleteTopicState().setName("foo").setTopicId(ZERO_UUID))

    TestUtils.assertFutureThrows(classOf[TopicDeletionDisabledException], controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
      ApiKeys.DELETE_TOPICS.latestVersion().toInt,
      hasClusterAuth = false,
      _ => util.Set.of("foo", "bar"),
      _ => util.Set.of("foo", "bar")))

    TestUtils.assertFutureThrows(classOf[InvalidRequestException], controllerApis.deleteTopics(ANONYMOUS_CONTEXT, request,
      1,
      hasClusterAuth = false,
      _ => util.Set.of("foo", "bar"),
      _ => util.Set.of("foo", "bar")))
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testCreatePartitionsRequest(validateOnly: Boolean): Unit = {
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(None, controller)
    val request = new CreatePartitionsRequestData()
    request.topics().add(new CreatePartitionsTopic().setName("foo").setAssignments(null).setCount(5))
    request.topics().add(new CreatePartitionsTopic().setName("bar").setAssignments(null).setCount(5))
    request.topics().add(new CreatePartitionsTopic().setName("bar").setAssignments(null).setCount(5))
    request.topics().add(new CreatePartitionsTopic().setName("bar").setAssignments(null).setCount(5))
    request.topics().add(new CreatePartitionsTopic().setName("baz").setAssignments(null).setCount(5))
    request.setValidateOnly(validateOnly)

    // Check if the controller is called correctly with the 'validateOnly' field set appropriately.
    when(controller.createPartitions(
      any(),
      ArgumentMatchers.eq(
        Collections.singletonList(
          new CreatePartitionsTopic().setName("foo").setAssignments(null).setCount(5))),
      ArgumentMatchers.eq(validateOnly))).thenReturn(CompletableFuture
      .completedFuture(Collections.singletonList(
        new CreatePartitionsTopicResult().setName("foo").
          setErrorCode(NONE.code()).
          setErrorMessage(null)
      )))
    assertEquals(Set(new CreatePartitionsTopicResult().setName("foo").
      setErrorCode(NONE.code()).
      setErrorMessage(null),
      new CreatePartitionsTopicResult().setName("bar").
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate topic name."),
      new CreatePartitionsTopicResult().setName("baz").
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code()).
        setErrorMessage(null)),
      controllerApis.createPartitions(ANONYMOUS_CONTEXT, request,
        _ => util.Set.of("foo", "bar")).get().asScala.toSet)
  }

  @Test
  def testCreatePartitionsAuthorization(): Unit = {
    val controller = new MockController.Builder()
      .newInitialTopic("foo", Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q"))
      .build()
    val authorizer = mock(classOf[Authorizer])
    val authorizerPlugin = Plugin.wrapInstance(authorizer, null, "authorizer.class.name")
    controllerApis = createControllerApis(Some(authorizerPlugin), controller)
    val requestData = new CreatePartitionsRequestData()
    requestData.topics().add(new CreatePartitionsTopic().setName("foo").setAssignments(null).setCount(2))
    requestData.topics().add(new CreatePartitionsTopic().setName("bar").setAssignments(null).setCount(10))
    val request = new CreatePartitionsRequest.Builder(requestData).build()

    val fooResource = new ResourcePattern(ResourceType.TOPIC, "foo", PatternType.LITERAL)
    val fooAction = new Action(AclOperation.ALTER, fooResource, 1, true, true)

    val barResource = new ResourcePattern(ResourceType.TOPIC, "bar", PatternType.LITERAL)
    val barAction = new Action(AclOperation.ALTER, barResource, 1, true, true)

    when(authorizer.authorize(
      any[RequestContext],
      any[util.List[Action]]
    )).thenAnswer { invocation =>
      val actions = invocation.getArgument[util.List[Action]](1).asScala
      val results = actions.map { action =>
        if (action == fooAction) AuthorizationResult.ALLOWED
        else if (action == barAction) AuthorizationResult.DENIED
        else throw new AssertionError(s"Unexpected action $action")
      }
      new util.ArrayList[AuthorizationResult](results.asJava)
    }

    val response = handleRequest[CreatePartitionsResponse](request, controllerApis)
    val results = response.data.results.asScala
    assertEquals(Some(Errors.NONE), results.find(_.name == "foo").map(result => Errors.forCode(result.errorCode)))
    assertEquals(Some(Errors.TOPIC_AUTHORIZATION_FAILED), results.find(_.name == "bar").map(result => Errors.forCode(result.errorCode)))
  }

  @ParameterizedTest(name = "testCreatePartitionsMutationQuota with throttle: {0}")
  @ValueSource(booleans = Array(true, false))
  def testCreatePartitionsMutationQuota(throttle: Boolean): Unit = {
    val topicName = "foo"
    val controller = new MockController.Builder()
      .newInitialTopic(topicName, Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q"), 1)
      .build()
    controllerApis = createControllerApis(None, controller, new Properties(), throttle)
    val requestData = new CreatePartitionsRequestData()
    requestData.topics().add(new CreatePartitionsTopic().setName(topicName).setAssignments(null).setCount(2))
    val request = new CreatePartitionsRequest.Builder(requestData).build()
    val expectedResponseDataUnthrottled = Set(new CreatePartitionsTopicResult().setName(topicName).
      setErrorCode(NONE.code()))
    val expectedResponseDataThrottled = Set(new CreatePartitionsTopicResult().setName(topicName).
      setErrorCode(THROTTLING_QUOTA_EXCEEDED.code()).
      setErrorMessage(THROTTLING_QUOTA_EXCEEDED.message()))
    val response = handleRequest[CreatePartitionsResponse](request, controllerApis)
    if (throttle) {
      assertEquals(expectedResponseDataThrottled, response.data.results().asScala.toSet)
      assertEquals(MockControllerMutationQuota.throttleTimeMs, response.throttleTimeMs())
    } else {
      assertEquals(expectedResponseDataUnthrottled, response.data.results().asScala.toSet)
      assertEquals(0, response.throttleTimeMs())
    }
  }

  @Test
  def testDeletePartitionsEnforcesExhaustedMutationQuota(): Unit = {
    val quotaMetrics = new org.apache.kafka.common.metrics.Metrics(time)
    val actualQuotaManager = new ControllerMutationQuotaManager(
      new org.apache.kafka.server.config.ClientQuotaManagerConfig(10, 1),
      quotaMetrics, time, "delete-partitions-", Optional.empty())
    try {
      actualQuotaManager.updateQuota(
        Optional.of(new ClientQuotaManager.UserEntity(KafkaPrincipal.ANONYMOUS.getName)),
        Optional.of(new ClientQuotaManager.ClientIdEntity(clientID)),
        Optional.of(org.apache.kafka.common.metrics.Quota.upperBound(1)))
      when(neverThrottlingClientControllerQuotaManager.newQuotaFor(
        any(classOf[Session]), any(classOf[RequestHeader]), any(classOf[Short])))
        .thenAnswer { invocation =>
          actualQuotaManager.newQuotaFor(invocation.getArgument[Session](0),
            invocation.getArgument[RequestHeader](1),
            invocation.getArgument[java.lang.Short](2).shortValue())
        }

      val controller = mock(classOf[Controller])
      when(controller.deletePartitions(any(), any(), anyBoolean())).thenAnswer { invocation =>
        val context = invocation.getArgument[ControllerRequestContext](0)
        val result = new DeletePartitionsTopicResult().setName("foo")
        try {
          context.applyPartitionChangeQuota(1)
        } catch {
          case error: ThrottlingQuotaExceededException =>
            result.setErrorCode(Errors.THROTTLING_QUOTA_EXCEEDED.code()).setErrorMessage(error.getMessage)
        }
        CompletableFuture.completedFuture(Collections.singletonList(result))
      }
      controllerApis = createControllerApis(None, controller)
      val requestData = new DeletePartitionsRequestData()
      requestData.topics().add(new DeletePartitionsTopic().setName("foo").setCount(1))
      val request = new DeletePartitionsRequest.Builder(requestData).build(0.toShort)
      val channelRequest = buildRequest(request)
      val quota = actualQuotaManager.newStrictQuotaFor(channelRequest.session, channelRequest.header)
      quota.record(1000)
      assertThrows(classOf[ThrottlingQuotaExceededException], () => quota.record(1))

      val response = handleRequest[DeletePartitionsResponse](request, controllerApis)
      assertEquals(Errors.THROTTLING_QUOTA_EXCEEDED.code(), response.data.results().get(0).errorCode())
      assertTrue(response.throttleTimeMs() > 0)
    } finally {
      actualQuotaManager.shutdown()
      quotaMetrics.close()
    }
  }

  @Test
  def testElectLeadersAuthorization(): Unit = {
    val authorizer = mock(classOf[Authorizer])
    val authorizerPlugin = Plugin.wrapInstance(authorizer, null, "authorizer.class.name")
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(Some(authorizerPlugin), controller)
    val request = new ElectLeadersRequest.Builder(
      ElectionType.PREFERRED,
      null,
      30000
    ).build()

    val resource = new ResourcePattern(ResourceType.CLUSTER, Resource.CLUSTER_NAME, PatternType.LITERAL)
    val actions = singletonList(new Action(AclOperation.ALTER, resource, 1, true, true))

    when(authorizer.authorize(
      any[RequestContext],
      ArgumentMatchers.eq(actions)
    )).thenReturn(singletonList(AuthorizationResult.DENIED))

    val response = handleRequest[ElectLeadersResponse](request, controllerApis)
    assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED, Errors.forCode(response.data.errorCode))
  }

  @Test
  def testElectLeadersHandledByController(): Unit = {
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(None, controller)
    val request = new ElectLeadersRequest.Builder(
      ElectionType.PREFERRED,
      null,
      30000
    ).build()

    val responseData = new ElectLeadersResponseData()
      .setErrorCode(Errors.NOT_CONTROLLER.code)

    when(controller.electLeaders(any[ControllerRequestContext],
      ArgumentMatchers.eq(request.data)
    )).thenReturn(CompletableFuture.completedFuture(responseData))

    val response = handleRequest[ElectLeadersResponse](request, controllerApis)
    assertEquals(Errors.NOT_CONTROLLER, Errors.forCode(response.data.errorCode))
  }

  @Test
  def testDeleteTopicsReturnsNotController(): Unit = {
    val topicId = Uuid.randomUuid()
    val topicName = "foo"
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(None, controller)
    val findNamesFuture = CompletableFuture.completedFuture(
      singletonMap(topicId, new ResultOrError(topicName))
    )
    when(controller.findTopicNames(
      any[ControllerRequestContext],
      ArgumentMatchers.eq(singleton(topicId))
    )).thenReturn(findNamesFuture)

    val findIdsFuture = CompletableFuture.completedFuture(
      Collections.emptyMap[String, ResultOrError[Uuid]]()
    )
    when(controller.findTopicIds(
      any[ControllerRequestContext],
      ArgumentMatchers.eq(Collections.emptySet())
    )).thenReturn(findIdsFuture)

    val deleteFuture = new CompletableFuture[util.Map[Uuid, ApiError]]()
    deleteFuture.completeExceptionally(new NotControllerException("Controller has moved"))
    when(controller.deleteTopics(
      any[ControllerRequestContext],
      ArgumentMatchers.eq(singleton(topicId))
    )).thenReturn(deleteFuture)

    val request = new DeleteTopicsRequest.Builder(
      new DeleteTopicsRequestData().setTopics(singletonList(
        new DeleteTopicState().setTopicId(topicId)
      ))
    ).build()

    val response = handleRequest[DeleteTopicsResponse](request, controllerApis)
    val topicIdResponse = response.data.responses.asScala.find(_.topicId == topicId).get
    assertEquals(Errors.NOT_CONTROLLER, Errors.forCode(topicIdResponse.errorCode))
  }

  @ParameterizedTest(name = "testDeleteTopicsMutationQuota with throttle: {0}")
  @ValueSource(booleans = Array(true, false))
  def testDeleteTopicsMutationQuota(throttle: Boolean): Unit = {
    val topicId = Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q")
    val topicName = "foo"
    val controller = new MockController.Builder()
      .newInitialTopic(topicName, topicId, 1)
      .build()
    controllerApis = createControllerApis(None, controller, new Properties(), throttle)
    val requestData = new DeleteTopicsRequestData().setTopics(singletonList(
      new DeleteTopicState().setTopicId(topicId)))
    val request = new DeleteTopicsRequest.Builder(requestData).build()
    val expectedResponseDataUnthrottled = Set(new DeletableTopicResult().setName(topicName).
      setTopicId(topicId).
      setErrorCode(NONE.code()))
    val expectedResponseDataThrottled = Set(new DeletableTopicResult().setName(topicName).
      setTopicId(topicId).
      setErrorCode(THROTTLING_QUOTA_EXCEEDED.code()).
      setErrorMessage(THROTTLING_QUOTA_EXCEEDED.message()))
    val response = handleRequest[DeleteTopicsResponse](request, controllerApis)
    if (throttle) {
      assertEquals(expectedResponseDataThrottled, response.data.responses().asScala.toSet)
      assertEquals(MockControllerMutationQuota.throttleTimeMs, response.throttleTimeMs())
    } else {
      assertEquals(expectedResponseDataUnthrottled, response.data.responses().asScala.toSet)
      assertEquals(0, response.throttleTimeMs())
    }
  }

  @Test
  def testAllocateProducerIdsReturnsNotController(): Unit = {
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(None, controller)
    // We construct the future here to mimic the logic in `QuorumController.allocateProducerIds`.
    // When an exception is raised on the original future, the `thenApply` future is also completed
    // exceptionally, but the underlying cause is wrapped in a `CompletionException`.
    val future = new CompletableFuture[ProducerIdsBlock]
    val thenApplyFuture = future.thenApply[AllocateProducerIdsResponseData] { result =>
      new AllocateProducerIdsResponseData()
        .setProducerIdStart(result.firstProducerId())
        .setProducerIdLen(result.size())
    }
    future.completeExceptionally(new NotControllerException("Controller has moved"))

    val request = new AllocateProducerIdsRequest.Builder(
      new AllocateProducerIdsRequestData()
        .setBrokerId(4)
        .setBrokerEpoch(93234),
      ApiKeys.ALLOCATE_PRODUCER_IDS.requestHeaderVersion(ApiKeys.ALLOCATE_PRODUCER_IDS.latestVersion)
    ).build()

    when(controller.allocateProducerIds(
      any[ControllerRequestContext],
      ArgumentMatchers.eq(request.data)
    )).thenReturn(thenApplyFuture)

    val response = handleRequest[AllocateProducerIdsResponse](request, controllerApis)
    assertEquals(Errors.NOT_CONTROLLER, response.error)
  }

  @Test
  def testAssignReplicasToDirs(): Unit = {
    val controller = mock(classOf[Controller])
    val authorizer = mock(classOf[Authorizer])
    val authorizerPlugin = Plugin.wrapInstance(authorizer, null, "authorizer.class.name")
    controllerApis = createControllerApis(Some(authorizerPlugin), controller)
    val request = new AssignReplicasToDirsRequest.Builder(new AssignReplicasToDirsRequestData(),
      ApiKeys.ASSIGN_REPLICAS_TO_DIRS.requestHeaderVersion(ApiKeys.ASSIGN_REPLICAS_TO_DIRS.latestVersion)).build()

    when(authorizer.authorize(any[RequestContext], ArgumentMatchers.eq(Collections.singletonList(new Action(
      AclOperation.CLUSTER_ACTION,
      new ResourcePattern(ResourceType.CLUSTER, Resource.CLUSTER_NAME, PatternType.LITERAL),
      1, true, true
    )))))
      .thenReturn(Collections.singletonList(AuthorizationResult.ALLOWED))
    when(controller.assignReplicasToDirs(any[ControllerRequestContext], ArgumentMatchers.eq(request.data)))
      .thenReturn(CompletableFuture.failedFuture[AssignReplicasToDirsResponseData](Errors.UNKNOWN_TOPIC_OR_PARTITION.exception()))

    val response = handleRequest[AssignReplicasToDirsResponse](request, controllerApis)
    assertEquals(new AssignReplicasToDirsResponseData().setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code()), response.data)
  }

  private val topicAclBinding = new AclBinding(new ResourcePattern(ResourceType.TOPIC, "foo", PatternType.LITERAL),
    new AccessControlEntry("User:*", "*", AclOperation.READ, AclPermissionType.ALLOW))
  private val clusterMirrorAclBinding = new AclBinding(new ResourcePattern(ResourceType.CLUSTER_MIRROR, "mirror", PatternType.LITERAL),
    new AccessControlEntry("User:*", "*", AclOperation.READ, AclPermissionType.ALLOW))

  private def createAllowAllAclsAuthorizer(): Authorizer = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(any(classOf[AuthorizableRequestContext]), any(classOf[util.List[Action]])))
      .thenReturn(singletonList(AuthorizationResult.ALLOWED))
    controllerApis = createControllerApis(Some(Plugin.wrapInstance(authorizer, null, "authorizer.class.name")),
      new MockController.Builder().build())
    authorizer
  }

  @Test
  def testCreateAclsReturnsUnsupportedVersionForClusterMirrorBelowV4(): Unit = {
    val authorizer = createAllowAllAclsAuthorizer()
    when(authorizer.createAcls(any(), any())).thenAnswer { invocation =>
      invocation.getArgument[util.List[AclBinding]](1).asScala
        .map(_ => CompletableFuture.completedFuture(AclCreateResult.SUCCESS): CompletionStage[AclCreateResult]).asJava
    }
    val data = new CreateAclsRequestData().setCreations(util.List.of(
      CreateAclsRequest.aclCreation(topicAclBinding),
      CreateAclsRequest.aclCreation(clusterMirrorAclBinding)))
    val version: Short = 3

    val response = handleRequest[CreateAclsResponse](
      CreateAclsRequest.parse(MessageUtil.toByteBufferAccessor(data, version), version), controllerApis)

    assertEquals(List(NONE.code, UNSUPPORTED_VERSION.code), response.results.asScala.map(_.errorCode).toList)
    verify(authorizer).createAcls(any(), ArgumentMatchers.eq(util.List.of(topicAclBinding)))
  }

  @Test
  def testDeleteAclsReturnsUnsupportedVersionForClusterMirrorBelowV4(): Unit = {
    val authorizer = createAllowAllAclsAuthorizer()
    val data = new DeleteAclsRequestData().setFilters(util.List.of(
      DeleteAclsRequest.deleteAclsFilter(topicAclBinding.toFilter),
      DeleteAclsRequest.deleteAclsFilter(clusterMirrorAclBinding.toFilter)))
    val version: Short = 3

    val response = handleRequest[DeleteAclsResponse](
      DeleteAclsRequest.parse(MessageUtil.toByteBufferAccessor(data, version), version), controllerApis)

    assertEquals(List(UNSUPPORTED_VERSION.code, UNSUPPORTED_VERSION.code), response.filterResults.asScala.map(_.errorCode).toList)
    verify(authorizer, never()).deleteAcls(any(), any())
  }

  @Test
  def testDescribeAclsReturnsUnsupportedVersionForClusterMirrorBelowV4(): Unit = {
    val authorizer = createAllowAllAclsAuthorizer()
    val data = new DescribeAclsRequestData()
      .setResourceTypeFilter(ResourceType.CLUSTER_MIRROR.code)
      .setResourceNameFilter("mirror")
      .setPatternTypeFilter(PatternType.LITERAL.code)
      .setPrincipalFilter("User:*")
      .setHostFilter("*")
      .setOperation(AclOperation.READ.code)
      .setPermissionType(AclPermissionType.ALLOW.code)
    val version: Short = 3

    val response = handleRequest[DescribeAclsResponse](
      DescribeAclsRequest.parse(MessageUtil.toByteBufferAccessor(data, version), version), controllerApis)

    assertEquals(UNSUPPORTED_VERSION, response.error.error)
    verify(authorizer, never()).acls(any())
  }

  private def handleRequest[T <: AbstractResponse](
    request: AbstractRequest,
    controllerApis: ControllerApis
  )(
    implicit classTag: ClassTag[T]
  ): T = {
    val req = buildRequest(request)

    controllerApis.handle(req, RequestLocal.noCaching)

    val capturedResponse: ArgumentCaptor[AbstractResponse] =
      ArgumentCaptor.forClass(classOf[AbstractResponse])
    verify(requestChannel).sendResponse(
      ArgumentMatchers.eq(req),
      capturedResponse.capture()
    )

    capturedResponse.getValue match {
      case response: T => response
      case response =>
        throw new ClassCastException(s"Expected response with type ${classTag.runtimeClass}, " +
          s"but found ${response.getClass}")
    }

  }

  @Test
  def testCompletableFutureExceptions(): Unit = {
    // This test simulates an error in a completable future as we return from the controller. We need to ensure
    // that any exception throw in the completion phase is properly captured and translated to an error response.
    val request = buildRequest(new FetchRequest(new FetchRequestData(), 12))
    val response = new FetchResponseData()
    val responseFuture = new CompletableFuture[ApiMessage]()
    val errorResponseFuture = new AtomicReference[AbstractResponse]()
    when(raftManager.handleRequest(any(), any(), any(), any())).thenReturn(responseFuture)
    when(requestChannel.sendResponse(any(), any())).thenAnswer { _ =>
      // Simulate an encoding failure in the initial fetch response
      throw new UnsupportedVersionException("Something went wrong")
    }.thenAnswer { invocation =>
      val resp = invocation.getArgument(1, classOf[AbstractResponse])
      errorResponseFuture.set(resp)
    }

    // Calling handle does not block since we do not call get() in ControllerApis
    controllerApis = createControllerApis(None, new MockController.Builder().build())
    controllerApis.handle(request, null)

    // When we complete this future, the completion stages will fire (including the error handler in ControllerApis#request)
    responseFuture.complete(response)

    // Now we should get an error response with UNSUPPORTED_VERSION
    val errorResponse = errorResponseFuture.get()
    assertEquals(1, errorResponse.errorCounts().getOrDefault(Errors.UNSUPPORTED_VERSION, 0))
  }

  @Test
  def testUnauthorizedControllerRegistrationRequest(): Unit = {
    val exception = assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleControllerRegistration(buildRequest(
        new ControllerRegistrationRequest(new ControllerRegistrationRequestData(), 0.toShort)))
    })
    assertTrue(exception.getMessage.contains("needs CLUSTER_ACTION permission"))
  }

  @Test
  def testUnauthorizedDescribeClusterRequest(): Unit = {
    val exception = assertThrows(classOf[ClusterAuthorizationException], () => {
      controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), new MockController.Builder().build())
      controllerApis.handleDescribeCluster(buildRequest(
        new DescribeClusterRequest(new DescribeClusterRequestData(), 1.toShort)))
    })
    assertTrue(exception.getMessage.contains("needs ALTER permission"))
  }

  private def deletePartitionsTopic(name: String, count: Int, allowCompacted: Boolean = false): DeletePartitionsTopic =
    new DeletePartitionsTopic().setName(name).setCount(count).setAllowCompacted(allowCompacted)

  private def deletePartitionsRequest(validateOnly: Boolean, topics: DeletePartitionsTopic*): DeletePartitionsRequest = {
    val data = new DeletePartitionsRequestData().setTimeoutMs(30000).setValidateOnly(validateOnly)
    topics.foreach(topic => data.topics().add(topic))
    new DeletePartitionsRequest.Builder(data).build(0.toShort)
  }

  private def deletePartitionsErrors(results: util.List[DeletePartitionsTopicResult]): Map[String, Errors] =
    results.asScala.map(result => result.name -> Errors.forCode(result.errorCode)).toMap

  /**
   * A controller that accepts every topic it is given.
   */
  private def controllerAcceptingDeletePartitions(): Controller = {
    val controller = mock(classOf[Controller])
    when(controller.deletePartitions(any(), any(), anyBoolean())).thenAnswer { invocation =>
      val results = new util.ArrayList[DeletePartitionsTopicResult]()
      invocation.getArgument[util.List[DeletePartitionsTopic]](1).forEach { topic =>
        results.add(new DeletePartitionsTopicResult().setName(topic.name))
      }
      CompletableFuture.completedFuture[util.List[DeletePartitionsTopicResult]](results)
    }
    controller
  }

  /**
   * An authorizer that allows exactly the given operations on the given topics. Every action that it is asked
   * about is added to `requested`.
   */
  private def topicAuthorizer(
    allowed: Set[(AclOperation, String)],
    requested: util.List[Action] = new util.ArrayList[Action]()
  ): Plugin[Authorizer] = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(any[RequestContext], any[util.List[Action]])).thenAnswer { invocation =>
      val actions = invocation.getArgument[util.List[Action]](1)
      requested.addAll(actions)
      new util.ArrayList[AuthorizationResult](actions.asScala.map { action =>
        val pattern = action.resourcePattern
        if (pattern.resourceType == ResourceType.TOPIC && pattern.patternType == PatternType.LITERAL &&
            allowed.contains((action.operation, pattern.name)))
          AuthorizationResult.ALLOWED
        else
          AuthorizationResult.DENIED
      }.asJava)
    }
    Plugin.wrapInstance(authorizer, null, "authorizer.class.name")
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsRequest(validateOnly: Boolean): Unit = {
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(None, controller)
    val request = new DeletePartitionsRequestData()
    request.topics().add(new DeletePartitionsTopic().setName("foo").setCount(2))
    request.topics().add(new DeletePartitionsTopic().setName("bar").setCount(3))
    request.topics().add(new DeletePartitionsTopic().setName("bar").setCount(3))
    request.topics().add(new DeletePartitionsTopic().setName("baz").setCount(1))
    request.setValidateOnly(validateOnly)

    // Check if the controller is called correctly with the 'validateOnly' field set appropriately.
    when(controller.deletePartitions(
      any(),
      ArgumentMatchers.eq(
        Collections.singletonList(
          new DeletePartitionsTopic().setName("foo").setCount(2))),
      ArgumentMatchers.eq(validateOnly))).thenReturn(CompletableFuture
      .completedFuture(Collections.singletonList(
        new DeletePartitionsTopicResult().setName("foo").
          setErrorCode(NONE.code()).
          setErrorMessage(null)
      )))

    assertEquals(Set(new DeletePartitionsTopicResult().setName("foo").
      setErrorCode(NONE.code()).
      setErrorMessage(null),
      new DeletePartitionsTopicResult().setName("bar").
        setErrorCode(INVALID_REQUEST.code()).
        setErrorMessage("Duplicate topic name."),
      new DeletePartitionsTopicResult().setName("baz").
        setErrorCode(TOPIC_AUTHORIZATION_FAILED.code()).
        setErrorMessage(null)),
      controllerApis.deletePartitions(ANONYMOUS_CONTEXT, request,
        _ => util.Set.of("foo", "bar")).get().asScala.toSet)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsAuthorizedByTopicDelete(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    val requested = new util.ArrayList[Action]()
    controllerApis = createControllerApis(
      Some(topicAuthorizer(Set((AclOperation.DELETE, "foo")), requested)), controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("foo", 2), deletePartitionsTopic("bar", 3)), controllerApis)

    assertEquals(Map("foo" -> NONE, "bar" -> TOPIC_AUTHORIZATION_FAILED), deletePartitionsErrors(response.data.results))
    // Deleting partitions deletes data: DELETE is the only operation that is checked, for both topics.
    assertEquals(Set(AclOperation.DELETE), requested.asScala.map(_.operation).toSet)
    assertEquals(Set(ResourceType.TOPIC), requested.asScala.map(_.resourcePattern.resourceType).toSet)
    assertEquals(Set("foo", "bar"), requested.asScala.map(_.resourcePattern.name).toSet)
    verify(controller).deletePartitions(any(),
      ArgumentMatchers.eq(singletonList(deletePartitionsTopic("foo", 2))), ArgumentMatchers.eq(validateOnly))
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsNotAuthorizedByAnyOtherTopicOperation(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    // The principal may do everything with the topic except delete it: ALTER, which is what adding partitions
    // needs, is neither required nor sufficient.
    val everythingButDelete: Set[(AclOperation, String)] =
      AclOperation.values.filter(_ != AclOperation.DELETE).map(operation => (operation, "foo")).toSet
    assertTrue(everythingButDelete.contains((AclOperation.ALTER, "foo")))
    controllerApis = createControllerApis(Some(topicAuthorizer(everythingButDelete)), controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("foo", 2)), controllerApis)

    assertEquals(Map("foo" -> TOPIC_AUTHORIZATION_FAILED), deletePartitionsErrors(response.data.results))
    assertNull(response.data.results.get(0).errorMessage)
    verify(controller, never()).deletePartitions(any(), any(), anyBoolean())
  }

  @Test
  def testCreatePartitionsNotAuthorizedByTopicDelete(): Unit = {
    // A principal that may start a drain cannot reopen it: reopening goes through CreatePartitions, which
    // needs ALTER as before.
    val controller = mock(classOf[Controller])
    when(controller.createPartitions(any(), any(), anyBoolean())).thenReturn(
      CompletableFuture.completedFuture[util.List[CreatePartitionsTopicResult]](util.List.of()))
    val requested = new util.ArrayList[Action]()
    controllerApis = createControllerApis(
      Some(topicAuthorizer(Set((AclOperation.DELETE, "foo")), requested)), controller)
    val requestData = new CreatePartitionsRequestData()
    requestData.topics().add(new CreatePartitionsTopic().setName("foo").setAssignments(null).setCount(5))

    val response = handleRequest[CreatePartitionsResponse](
      new CreatePartitionsRequest.Builder(requestData).build(), controllerApis)

    assertEquals(List(TOPIC_AUTHORIZATION_FAILED),
      response.data.results.asScala.map(result => Errors.forCode(result.errorCode)).toList)
    assertEquals(Set(AclOperation.ALTER), requested.asScala.map(_.operation).toSet)
    // The topic is not among those that the controller is asked to change.
    verify(controller).createPartitions(any(), ArgumentMatchers.eq(util.List.of[CreatePartitionsTopic]()), anyBoolean())
  }

  @Test
  def testDeleteAndAlterPermissionsAuthorizeDeletingAndReopening(): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    when(controller.createPartitions(any(), any(), anyBoolean())).thenReturn(CompletableFuture.completedFuture(
      singletonList(new CreatePartitionsTopicResult().setName("foo"))))
    controllerApis = createControllerApis(
      Some(topicAuthorizer(Set((AclOperation.DELETE, "foo"), (AclOperation.ALTER, "foo")))), controller)

    val deleteResponse = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly = false,
      deletePartitionsTopic("foo", 2)), controllerApis)
    assertEquals(Map("foo" -> NONE), deletePartitionsErrors(deleteResponse.data.results))

    val createData = new CreatePartitionsRequestData()
    createData.topics().add(new CreatePartitionsTopic().setName("foo").setAssignments(null).setCount(5))
    val createResponse = handleRequest[CreatePartitionsResponse](
      new CreatePartitionsRequest.Builder(createData).build(), controllerApis)
    assertEquals(List(NONE), createResponse.data.results.asScala.map(result => Errors.forCode(result.errorCode)).toList)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsMixedAuthorizedUnauthorizedAndDuplicateTopics(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    // The principal may delete "foo", "dup" and "qux", but "dup" is named twice.
    controllerApis = createControllerApis(Some(topicAuthorizer(Set(
      (AclOperation.DELETE, "foo"), (AclOperation.DELETE, "dup"), (AclOperation.DELETE, "qux")))), controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("foo", 2),
      deletePartitionsTopic("dup", 3),
      deletePartitionsTopic("bar", 1),
      deletePartitionsTopic("dup", 4),
      deletePartitionsTopic("qux", 7, allowCompacted = true)), controllerApis)

    assertEquals(4, response.data.results.size, "A topic that is named twice is answered once")
    assertEquals(Map(
      "foo" -> NONE,
      "dup" -> INVALID_REQUEST,
      "bar" -> TOPIC_AUTHORIZATION_FAILED,
      "qux" -> NONE), deletePartitionsErrors(response.data.results))
    assertEquals("Duplicate topic name.", response.data.results.asScala.find(_.name == "dup").get.errorMessage)

    val topics: ArgumentCaptor[util.List[DeletePartitionsTopic]] = ArgumentCaptor.forClass(classOf[util.List[DeletePartitionsTopic]])
    verify(controller).deletePartitions(any(), topics.capture(), ArgumentMatchers.eq(validateOnly))
    assertEquals(Set(deletePartitionsTopic("foo", 2), deletePartitionsTopic("qux", 7, allowCompacted = true)),
      topics.getValue.asScala.toSet)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsDuplicateOfUnauthorizedTopicIsReportedAsDuplicate(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    val requested = new util.ArrayList[Action]()
    controllerApis = createControllerApis(Some(topicAuthorizer(Set.empty, requested)), controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("secret", 2), deletePartitionsTopic("secret", 2)), controllerApis)

    // The duplicate is rejected before authorization, which the topic is then not submitted to.
    assertEquals(Map("secret" -> INVALID_REQUEST), deletePartitionsErrors(response.data.results))
    assertFalse(requested.asScala.exists(_.resourcePattern.name == "secret"))
    verify(controller, never()).deletePartitions(any(), any(), anyBoolean())
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsDisabledByDeleteTopicEnable(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    val props = new Properties()
    props.put(ServerConfigs.DELETE_TOPIC_ENABLE_CONFIG, "false")
    controllerApis = createControllerApis(None, controller, props)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("foo", 2), deletePartitionsTopic("bar", 1, allowCompacted = true)), controllerApis)

    assertEquals(Map("foo" -> TOPIC_DELETION_DISABLED, "bar" -> TOPIC_DELETION_DISABLED),
      deletePartitionsErrors(response.data.results))
    response.data.results.forEach(result => assertEquals(TOPIC_DELETION_DISABLED.message, result.errorMessage))
    assertEquals(0, response.throttleTimeMs)
    // No drain is recorded and nothing is validated: the controller is not asked at all.
    verify(controller, never()).deletePartitions(any(), any(), anyBoolean())
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsDisabledStillReportsUnauthorizedAndDuplicateTopics(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    val props = new Properties()
    props.put(ServerConfigs.DELETE_TOPIC_ENABLE_CONFIG, "false")
    controllerApis = createControllerApis(
      Some(topicAuthorizer(Set((AclOperation.DELETE, "foo"), (AclOperation.DELETE, "dup")))), controller, props)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("foo", 2),
      deletePartitionsTopic("bar", 2),
      deletePartitionsTopic("dup", 2),
      deletePartitionsTopic("dup", 2)), controllerApis)

    // The switch is evaluated after authorization, so that it reveals nothing about a topic that the principal
    // may not delete.
    assertEquals(Map(
      "foo" -> TOPIC_DELETION_DISABLED,
      "bar" -> TOPIC_AUTHORIZATION_FAILED,
      "dup" -> INVALID_REQUEST), deletePartitionsErrors(response.data.results))
    verify(controller, never()).deletePartitions(any(), any(), anyBoolean())
  }

  @Test
  def testDeletePartitionsEnabledByDefaultAndWhenDeleteTopicEnableIsTrue(): Unit = {
    Seq(new Properties(), {
      val props = new Properties()
      props.put(ServerConfigs.DELETE_TOPIC_ENABLE_CONFIG, "true")
      props
    }).foreach { props =>
      val controller = controllerAcceptingDeletePartitions()
      controllerApis = createControllerApis(None, controller, props)

      val results = controllerApis.deletePartitions(ANONYMOUS_CONTEXT,
        deletePartitionsRequest(validateOnly = false, deletePartitionsTopic("foo", 2)).data,
        _ => util.Set.of("foo")).get()

      assertEquals(Map("foo" -> NONE), deletePartitionsErrors(results))
      verify(controller).deletePartitions(any(), any(), ArgumentMatchers.eq(false))
      controllerApis.close()
    }
  }

  @Test
  def testCreatePartitionsUnaffectedByDeleteTopicEnable(): Unit = {
    // Reopening a draining partition goes through CreatePartitions, which the switch does not cover.
    val controller = mock(classOf[Controller])
    when(controller.createPartitions(any(), any(), anyBoolean())).thenReturn(CompletableFuture.completedFuture(
      singletonList(new CreatePartitionsTopicResult().setName("foo"))))
    val props = new Properties()
    props.put(ServerConfigs.DELETE_TOPIC_ENABLE_CONFIG, "false")
    controllerApis = createControllerApis(None, controller, props)
    val request = new CreatePartitionsRequestData()
    request.topics().add(new CreatePartitionsTopic().setName("foo").setAssignments(util.List.of()).setCount(5))

    val results = controllerApis.createPartitions(ANONYMOUS_CONTEXT, request, _ => util.Set.of("foo")).get()

    assertEquals(List(NONE), results.asScala.map(result => Errors.forCode(result.errorCode)).toList)
    verify(controller).createPartitions(any(),
      ArgumentMatchers.eq(singletonList(new CreatePartitionsTopic().setName("foo").setAssignments(util.List.of()).setCount(5))),
      ArgumentMatchers.eq(false))
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsPassesCountAllowCompactedAndValidateOnlyToController(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    controllerApis = createControllerApis(None, controller)
    val request = buildRequest(deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("compacted", 1, allowCompacted = true),
      deletePartitionsTopic("plain", 12),
      // The controller validates the count: it is not checked here.
      deletePartitionsTopic("zero", 0),
      deletePartitionsTopic("negative", -3, allowCompacted = true)))
    val expectedDeadlineNs = time.nanoseconds() + TimeUnit.MILLISECONDS.toNanos(30000)

    controllerApis.handle(request, RequestLocal.noCaching)

    val context: ArgumentCaptor[ControllerRequestContext] = ArgumentCaptor.forClass(classOf[ControllerRequestContext])
    val topics: ArgumentCaptor[util.List[DeletePartitionsTopic]] = ArgumentCaptor.forClass(classOf[util.List[DeletePartitionsTopic]])
    verify(controller).deletePartitions(context.capture(), topics.capture(), ArgumentMatchers.eq(validateOnly))
    assertEquals(Map(
      "compacted" -> (1, true),
      "plain" -> (12, false),
      "zero" -> (0, false),
      "negative" -> (-3, true)),
      topics.getValue.asScala.map(topic => topic.name -> (topic.count, topic.allowCompacted)).toMap)
    assertEquals(4, topics.getValue.size)
    assertEquals(KafkaPrincipal.ANONYMOUS, context.getValue.principal)
    assertEquals(ApiKeys.DELETE_PARTITIONS.id, context.getValue.requestHeader.requestApiKey)
    // The timeout of the request bounds the wait for the controller to accept the drain.
    assertEquals(util.OptionalLong.of(expectedDeadlineNs), context.getValue.deadlineNs)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsReturnsControllerErrors(validateOnly: Boolean): Unit = {
    val controllerResults = Seq(
      new DeletePartitionsTopicResult().setName("accepted"),
      new DeletePartitionsTopicResult().setName("too-many").setErrorCode(INVALID_PARTITIONS.code)
        .setErrorMessage("The topic too-many currently has 3 partition(s); 5 would not be a decrease."),
      new DeletePartitionsTopicResult().setName("missing").setErrorCode(UNKNOWN_TOPIC_OR_PARTITION.code)
        .setErrorMessage("This server does not host this topic-partition."),
      new DeletePartitionsTopicResult().setName("__consumer_offsets").setErrorCode(INVALID_TOPIC_EXCEPTION.code)
        .setErrorMessage("Partitions of the internal topic __consumer_offsets cannot be deleted."),
      new DeletePartitionsTopicResult().setName("compacted").setErrorCode(INVALID_REQUEST.code)
        .setErrorMessage("The topic compacted is compacted."),
      new DeletePartitionsTopicResult().setName("old-metadata").setErrorCode(UNSUPPORTED_VERSION.code)
        .setErrorMessage("The metadata version does not support partition deletion."),
      new DeletePartitionsTopicResult().setName("throttled").setErrorCode(THROTTLING_QUOTA_EXCEEDED.code)
        .setErrorMessage(THROTTLING_QUOTA_EXCEEDED.message),
      new DeletePartitionsTopicResult().setName("timed-out").setErrorCode(REQUEST_TIMED_OUT.code)
        .setErrorMessage(REQUEST_TIMED_OUT.message))
    val controller = mock(classOf[Controller])
    when(controller.deletePartitions(any(), any(), ArgumentMatchers.eq(validateOnly)))
      .thenReturn(CompletableFuture.completedFuture[util.List[DeletePartitionsTopicResult]](controllerResults.asJava))
    controllerApis = createControllerApis(None, controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      controllerResults.map(result => deletePartitionsTopic(result.name, 1)): _*), controllerApis)

    // Errors and messages of the controller reach the client unchanged.
    assertEquals(controllerResults.toSet, response.data.results.asScala.toSet)
    assertEquals(controllerResults.size, response.data.results.size)
    assertEquals(0, response.throttleTimeMs)
  }

  @Test
  def testDeletePartitionsCombinesLocalAndControllerErrors(): Unit = {
    val controller = mock(classOf[Controller])
    when(controller.deletePartitions(any(), any(), anyBoolean())).thenReturn(CompletableFuture.completedFuture(
      singletonList(new DeletePartitionsTopicResult().setName("foo").setErrorCode(INVALID_PARTITIONS.code)
        .setErrorMessage("invalid count"))))
    controllerApis = createControllerApis(None, controller)

    val results = controllerApis.deletePartitions(ANONYMOUS_CONTEXT,
      deletePartitionsRequest(validateOnly = false,
        deletePartitionsTopic("foo", 9), deletePartitionsTopic("bar", 1)).data,
      _ => util.Set.of("foo")).get()

    assertEquals(Map("foo" -> INVALID_PARTITIONS, "bar" -> TOPIC_AUTHORIZATION_FAILED), deletePartitionsErrors(results))
    assertEquals("invalid count", results.asScala.find(_.name == "foo").get.errorMessage)
  }

  @Test
  def testDeletePartitionsControllerFailureIsReportedForEveryTopic(): Unit = {
    val controller = mock(classOf[Controller])
    when(controller.deletePartitions(any(), any(), anyBoolean())).thenReturn(
      CompletableFuture.failedFuture[util.List[DeletePartitionsTopicResult]](new NotControllerException("Controller has moved")))
    controllerApis = createControllerApis(None, controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly = false,
      deletePartitionsTopic("foo", 2), deletePartitionsTopic("bar", 3)), controllerApis)

    assertEquals(Map("foo" -> NOT_CONTROLLER, "bar" -> NOT_CONTROLLER), deletePartitionsErrors(response.data.results))
  }

  @Test
  def testDeletePartitionsOnInactiveControllerReturnsNotController(): Unit = {
    val controller = new MockController.Builder()
      .newInitialTopic("foo", Uuid.fromString("vZKYST0pSA2HO5x_6hoO2Q"), 3)
      .build()
    controller.setActive(false)
    controllerApis = createControllerApis(None, controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly = false,
      deletePartitionsTopic("foo", 2)), controllerApis)

    assertEquals(Map("foo" -> NOT_CONTROLLER), deletePartitionsErrors(response.data.results))
  }

  @Test
  def testDeletePartitionsWithoutEligibleTopicsDoesNotCallController(): Unit = {
    val controller = mock(classOf[Controller])
    controllerApis = createControllerApis(None, controller)

    // No topic at all.
    assertTrue(controllerApis.deletePartitions(ANONYMOUS_CONTEXT,
      deletePartitionsRequest(validateOnly = false).data, _ => util.Set.of[String]()).get().isEmpty)

    // Only unauthorized topics.
    assertEquals(Map("foo" -> TOPIC_AUTHORIZATION_FAILED, "bar" -> TOPIC_AUTHORIZATION_FAILED),
      deletePartitionsErrors(controllerApis.deletePartitions(ANONYMOUS_CONTEXT,
        deletePartitionsRequest(validateOnly = false,
          deletePartitionsTopic("foo", 1), deletePartitionsTopic("bar", 1)).data,
        _ => util.Set.of[String]()).get()))

    // Only duplicates.
    assertEquals(Map("foo" -> INVALID_REQUEST),
      deletePartitionsErrors(controllerApis.deletePartitions(ANONYMOUS_CONTEXT,
        deletePartitionsRequest(validateOnly = false,
          deletePartitionsTopic("foo", 1), deletePartitionsTopic("foo", 2), deletePartitionsTopic("foo", 3)).data,
        _ => util.Set.of("foo")).get()))

    verify(controller, never()).deletePartitions(any(), any(), anyBoolean())
  }

  @Test
  def testDeletePartitionsAuthorizesOnlyTopicsThatAreNotDuplicates(): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    controllerApis = createControllerApis(None, controller)
    val submitted = new util.ArrayList[String]()

    controllerApis.deletePartitions(ANONYMOUS_CONTEXT,
      deletePartitionsRequest(validateOnly = false,
        deletePartitionsTopic("foo", 1), deletePartitionsTopic("dup", 2), deletePartitionsTopic("dup", 2)).data,
      topics => {
        submitted.addAll(topics)
        new util.HashSet[String](topics)
      }).get()

    assertEquals(util.List.of("foo"), submitted)
  }

  @ParameterizedTest(name = "testDeletePartitionsMutationQuota with throttle: {0}")
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsMutationQuota(throttle: Boolean): Unit = {
    // The controller charges the quota with the number of partitions that the request adds to the drain.
    val controller = mock(classOf[Controller])
    when(controller.deletePartitions(any(), any(), anyBoolean())).thenAnswer { invocation =>
      val context = invocation.getArgument[ControllerRequestContext](0)
      val result = new DeletePartitionsTopicResult().setName("foo")
      try {
        context.applyPartitionChangeQuota(3)
      } catch {
        case e: ThrottlingQuotaExceededException =>
          result.setErrorCode(THROTTLING_QUOTA_EXCEEDED.code).setErrorMessage(e.getMessage)
      }
      CompletableFuture.completedFuture(singletonList(result))
    }
    controllerApis = createControllerApis(None, controller, new Properties(), throttle)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly = false,
      deletePartitionsTopic("foo", 2)), controllerApis)

    if (throttle) {
      assertEquals(Set(new DeletePartitionsTopicResult().setName("foo").
        setErrorCode(THROTTLING_QUOTA_EXCEEDED.code()).
        setErrorMessage(MockControllerMutationQuota.errorMessage)), response.data.results().asScala.toSet)
      assertEquals(MockControllerMutationQuota.throttleTimeMs, response.throttleTimeMs())
    } else {
      assertEquals(Set(new DeletePartitionsTopicResult().setName("foo").setErrorCode(NONE.code())),
        response.data.results().asScala.toSet)
      assertEquals(0, response.throttleTimeMs())
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDeletePartitionsUsesStrictMutationQuotaFromVersionZero(validateOnly: Boolean): Unit = {
    val controller = controllerAcceptingDeletePartitions()
    controllerApis = createControllerApis(None, controller)

    handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly,
      deletePartitionsTopic("foo", 2)), controllerApis)

    // Strict enforcement starts at the first version of the API, for validation requests as well.
    verify(neverThrottlingClientControllerQuotaManager).newQuotaFor(
      any(classOf[Session]), any(classOf[RequestHeader]), ArgumentMatchers.eq(0.toShort))
  }

  @Test
  def testDeletePartitionsUnauthorizedTopicsAreNotChargedToTheMutationQuota(): Unit = {
    val controller = mock(classOf[Controller])
    val quota = MockControllerMutationQuota(Integer.MAX_VALUE)
    when(neverThrottlingClientControllerQuotaManager.newQuotaFor(
      any(classOf[Session]), any(classOf[RequestHeader]), any(classOf[Short]))).thenReturn(quota)
    controllerApis = createControllerApis(Some(createDenyAllAuthorizer()), controller)

    val response = handleRequest[DeletePartitionsResponse](deletePartitionsRequest(validateOnly = false,
      deletePartitionsTopic("foo", 2)), controllerApis)

    assertEquals(Map("foo" -> TOPIC_AUTHORIZATION_FAILED), deletePartitionsErrors(response.data.results))
    assertEquals(0.0, quota.permitsRecorded)
    assertEquals(0, response.throttleTimeMs)
  }

  @AfterEach
  def tearDown(): Unit = {
    quotasNeverThrottleControllerMutations.shutdown()
    quotasAlwaysThrottleControllerMutations.shutdown()
    if (controllerApis != null && !controllerApis.isClosed)
      controllerApis.close()
  }
}
