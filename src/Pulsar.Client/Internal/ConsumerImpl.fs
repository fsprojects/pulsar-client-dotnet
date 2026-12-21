namespace Pulsar.Client.Api

open System.Collections

open System.Diagnostics
open System.Threading.Tasks
open FSharp.UMX
open System.Collections.Generic
open System
open Pulsar.Client.Schema
open Pulsar.Client.Transaction
open Pulsar.Client.Internal
open Pulsar.Client.Common
open Microsoft.Extensions.Logging
open System.IO
open ProtoBuf
open pulsar.proto
open System.Threading
open System.Timers
open ConsumerBase
open System.Threading.Channels
open System.Runtime.CompilerServices

type internal ParseResult<'T> =
    | ParseOk of struct(byte[]*'T)
    | ParseError of CommandAck.ValidationError

type internal ConsumerTickType =
    | StatTick
    | ChunkTick

type internal ConsumerMessage<'T> =
    | ConnectionOpened
    | ConnectionFailed of exn
    | ConnectionClosed of ClientCnx
    | ReachedEndOfTheTopic
    | MessageReceived of struct(RawMessage * ClientCnx)
    | Receive of ReceiveCallback<'T>
    | BatchReceive of ReceiveCallbacks<'T>
    | SendBatchByTimeout
    | Acknowledge of struct(MessageId * AckType * (Transaction * TaskCompletionSource<Unit>) option)
    | NegativeAcknowledge of MessageId
    | RedeliverUnacknowledged of RedeliverSet
    | RedeliverAllUnacknowledged of TaskCompletionSource<unit> option
    | SeekAsync of SeekType * TaskCompletionSource<unit>
    | HasMessageAvailable of TaskCompletionSource<bool>
    | ActiveConsumerChanged of bool
    | Close of TaskCompletionSource<unit>
    | Unsubscribe of TaskCompletionSource<unit>
    | Tick of ConsumerTickType
    | GetStats of TaskCompletionSource<ConsumerStats>
    | ReconsumeLater of Message<'T> * AckType * TimeStamp * TaskCompletionSource<unit>
    | CancelWaiter of Waiter<'T>
    | CancelBatchWaiter of BatchWaiter<'T>
    | AckReceipt of RequestId
    | AckError of RequestId * exn
    | ClearIncomingMessagesAndGetMessageNumber of TaskCompletionSource<int>
    | IncreaseAvailablePermits of int

type internal ConsumerInitInfo<'T> =
    {
        TopicName: TopicName
        Schema: ISchema<'T>
        SchemaProvider: MultiVersionSchemaInfoProvider option
        Metadata: PartitionedTopicMetadata
    }

type internal ConsumerImpl<'T> (consumerConfig: ConsumerConfiguration<'T>, clientConfig: PulsarClientConfiguration,
                           topicName: TopicName, getConnection: Broker * int -> Task<ClientCnx>,
                           partitionIndex: int, hasParentConsumer: bool, startMessageId: MessageId option,
                           startMessageRollbackDuration: TimeSpan, lookup: ILookupService,
                           createTopicIfDoesNotExist: bool, schema: ISchema<'T>,
                           schemaProvider: MultiVersionSchemaInfoProvider option,
                           interceptors: ConsumerInterceptors<'T>, cleanup: ConsumerImpl<'T> -> unit) as this =

    [<Literal>]
    let MAX_REDELIVER_UNACKNOWLEDGED = 1000
    let _this = this :> IConsumer<'T>
    let consumerName = getConsumerName consumerConfig.ConsumerName
    let consumerId = Generators.getNextConsumerId()
    let incomingMessages = Queue<Message<'T>>()
    let waiters = LinkedList<Waiter<'T>>()
    let batchWaiters = LinkedList<BatchWaiter<'T>>()
    let subscribeTsc = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
    let ackRequests = Dictionary<RequestId, MessageId * AckType * TxnId * TaskCompletionSource<unit> * ClientCnx>()
    let prefix = $"consumer({consumerId}, {consumerName}, {partitionIndex})"
    let createConsumerStartTime = Stopwatch.GetTimestamp()
    let mutable hasReachedEndOfTopic = false
    let mutable avalablePermits = 0
    let mutable mailboxRecoveryInProgress = false
    let mutable mailboxRecoveriesSinceLastMessage = 0
    // the connection the mailbox is closing the consumer on, for a close that is finished without the mailbox
    let mutable closingConnection: ClientCnx option = None
    // Set when the mailbox gets to a close, and never reset. An unsubscribe leaves the consumer Closing as well, but
    // it can fail, and then the consumer is open again.
    let mutable closeStarted = false
    let mutable startMessageId =
        match startMessageId with
        | Some startMsgId ->
            match startMsgId.ChunkMessageIds with
            | Some chunkMessageIds when chunkMessageIds.Length > 0 ->
                Some(chunkMessageIds[0])
            | _ -> Some(startMsgId)
        | None -> None
    let mutable lastMessageIdInBroker = MessageId.Earliest
    let mutable lastDequeuedMessageId = MessageId.Earliest
    let mutable duringSeek: (MessageId * TaskCompletionSource<unit>) option = None
    let mutable hasSoughtByTimestamp = false
    let initialStartMessageId = startMessageId
    let mutable incomingMessagesSize = 0L
    let mutable currentConsumerEpoch: ConsumerEpoch = %0UL
    let deadLettersProcessor = consumerConfig.DeadLetterProcessor topicName
    let isDurable = consumerConfig.SubscriptionMode = SubscriptionMode.Durable
    let stats =
        if clientConfig.StatsInterval = TimeSpan.Zero then
            ConsumerStatsImpl.CONSUMER_STATS_DISABLED
        else
            ConsumerStatsImpl(prefix) :> IConsumerStatsRecorder

    let statTimer = new Timer()
    let chunkTimer = new Timer()
    let startStatTimer () =
        if clientConfig.StatsInterval <> TimeSpan.Zero then
            statTimer.Interval <- clientConfig.StatsInterval.TotalMilliseconds
            statTimer.AutoReset <- true
            statTimer.Elapsed.Add(fun _ -> post this.Mb (Tick StatTick))
            statTimer.Start()

    let startChunkTimer () =
        if consumerConfig.ExpireTimeOfIncompleteChunkedMessage <> TimeSpan.Zero then
            chunkTimer.Interval <- consumerConfig.ExpireTimeOfIncompleteChunkedMessage.TotalMilliseconds
            chunkTimer.AutoReset <- true
            chunkTimer.Elapsed.Add(fun _ -> post this.Mb (Tick ChunkTick))
            chunkTimer.Start()

    let connectionHandler =
        ConnectionHandler(prefix,
                          getConnection,
                          lookup,
                          topicName.CompleteTopicName,
                          (fun _ -> post this.Mb ConsumerMessage.ConnectionOpened),
                          (fun ex -> post this.Mb (ConsumerMessage.ConnectionFailed ex)),
                          Backoff({ BackoffConfig.Default with
                                        Initial = clientConfig.InitialBackoffInterval
                                        Max = clientConfig.MaxBackoffInterval }))

    let consumerTxnOperations =
        {
            ClearIncomingMessagesAndGetMessageNumber = fun () ->
                postAndAsyncReply this.Mb ConsumerMessage.ClearIncomingMessagesAndGetMessageNumber |> Async.AwaitTask
            IncreaseAvailablePermits = fun permits ->
                post this.Mb (ConsumerMessage.IncreaseAvailablePermits permits)
        }

    let hasMoreMessages (lastMessageIdInBroker: MessageId) (lastDequeuedMessage: MessageId) (inclusive: bool) =
        if (inclusive && lastMessageIdInBroker >= lastDequeuedMessage && lastMessageIdInBroker.EntryId <> %(-1L)) then
            true
        elif (not inclusive && lastMessageIdInBroker > lastDequeuedMessage && lastMessageIdInBroker.EntryId <> %(-1L)) then
            true
        else
            false

    let increaseAvailablePermits delta =
        avalablePermits <- avalablePermits + delta
        if avalablePermits >= incomingMessages.Count / 2 then
            this.SendFlowPermits avalablePermits
            avalablePermits <- 0

    /// Clear the internal receiver queue and returns the message id of what was the 1st message in the queue that was not seen by the application
    let clearReceiverQueue() =
        let nextMsg =
            if incomingMessages.Count > 0 then
                let nextMessageInQueue = incomingMessages.Dequeue().MessageId
                incomingMessagesSize <- 0L
                incomingMessages.Clear()
                Some nextMessageInQueue
            else
                None
        match duringSeek with
        | Some (seekMsgId, channel) ->
            duringSeek <- None
            Some seekMsgId, Some channel
        | None when isDurable ->
            startMessageId, None
        | _  ->
            match nextMsg with
            | Some nextMessageInQueue ->
                let previousMessage =
                    match nextMessageInQueue.Type with
                    | Batch (index, acker) ->
                        // Get on the previous message within the current batch
                        { nextMessageInQueue with Type = Batch(index - %1, acker) }
                    | MessageIdType.Single ->
                        // Get on previous message in previous entry
                        { nextMessageInQueue with EntryId = nextMessageInQueue.EntryId - %1L }
                Some previousMessage, None
            | None ->
                if lastDequeuedMessageId <> MessageId.Earliest then
                    // If the queue was empty we need to restart from the message just after the last one that has been dequeued
                    // in the past
                    Some lastDequeuedMessageId, None
                else
                    // No message was received or dequeued by this consumer. Next message would still be the startMessageId
                    startMessageId, None

    let getLastMessageIdAsync() =

        let rec internalGetLastMessageIdAsync(backoff: Backoff, remainingTimeMs: int) =
            async {
                match connectionHandler.ConnectionState with
                | Ready clientCnx ->
                    let requestId = Generators.getNextRequestId()
                    let payload = Commands.newGetLastMessageId consumerId requestId
                    try
                        let! response = clientCnx.SendAndWaitForReply requestId payload |> Async.AwaitTask
                        return response |> PulsarResponseType.GetLastMessageId
                    with
                    | Flatten ex ->
                        Log.Logger.LogError(ex, "{0} failed getLastMessageId", prefix)
                        return reraize ex
                | _ ->
                    let nextDelay = Math.Min(backoff.Next(), remainingTimeMs)
                    if nextDelay <= 0 then
                        return
                            "Couldn't get the last message id withing configured timeout"
                            |> TimeoutException
                            |> raise
                    else
                        Log.Logger.LogWarning("{0} Could not get connection while GetLastMessageId -- Will try again in {1} ms",
                                              prefix, nextDelay)
                        do! Async.Sleep nextDelay
                        return! internalGetLastMessageIdAsync(backoff, remainingTimeMs - nextDelay)
            }

        match connectionHandler.ConnectionState with
        | Closing | Closed ->
            "Consumer is already closed"
            |> AlreadyClosedException
            |> Task.FromException<LastMessageIdResult>
        | _ ->
            let backoff = Backoff { BackoffConfig.Default with
                                        Initial = TimeSpan.FromMilliseconds(100.0)
                                        Max = (clientConfig.OperationTimeout + clientConfig.OperationTimeout)}
            internalGetLastMessageIdAsync(backoff, int clientConfig.OperationTimeout.TotalMilliseconds) |> Async.StartAsTask

    let redeliverMessages messages =
        post this.Mb (RedeliverUnacknowledged messages)

    let unAckedMessageRedeliver messages =
        interceptors.OnAckTimeoutSend(this, messages)
        redeliverMessages messages

    let negativeAcksRedeliver messages =
        interceptors.OnNegativeAcksSend(this, messages)
        redeliverMessages messages

    let unAckedMessageTracker =
        if consumerConfig.AckTimeout > TimeSpan.Zero then
            if consumerConfig.AckTimeoutTickTime > TimeSpan.Zero then
                let tickDuration = if consumerConfig.AckTimeout > consumerConfig.AckTimeoutTickTime then consumerConfig.AckTimeoutTickTime else consumerConfig.AckTimeout
                UnAckedMessageTracker(prefix, consumerConfig.AckTimeout, tickDuration, unAckedMessageRedeliver) :> IUnAckedMessageTracker
            else
                UnAckedMessageTracker(prefix, consumerConfig.AckTimeout, consumerConfig.AckTimeout, unAckedMessageRedeliver) :> IUnAckedMessageTracker
        else
            UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED

    let negativeAcksTracker = NegativeAcksTracker(prefix, consumerConfig.NegativeAckRedeliveryDelay, negativeAcksRedeliver)

    let batchAckers = Dictionary<struct(LedgerId*EntryId), BatchMessageAcker>()

    let getConnectionState() = connectionHandler.ConnectionState
    let sendAckPayload (cnx: ClientCnx) payload = cnx.Send payload

    let acksGroupingTracker =
        if topicName.IsPersistent then
            AcknowledgmentsGroupingTracker(prefix, consumerId, consumerConfig.AcknowledgementsGroupTime, getConnectionState, sendAckPayload) :> IAcknowledgmentsGroupingTracker
        else
            AcknowledgmentsGroupingTracker.NonPersistentAcknowledgmentGroupingTracker

    let trackMessage msgId =
        if not hasParentConsumer then
            unAckedMessageTracker.Add msgId

    let untrackMessage msgId =
        if not hasParentConsumer then
            unAckedMessageTracker.Remove msgId

    let untrackMessagesTill msgId =
        if not hasParentConsumer then
            unAckedMessageTracker.RemoveMessagesTill msgId
        else
            zeroTask

    let sendAcknowledge (messageId: MessageId) ackType properties =
        match ackType with
        | Individual ->
            match messageId.Type with
            | MessageIdType.Single ->
                untrackMessage messageId
                stats.IncrementNumAcksSent(1)
            | Batch (_, batch) ->
                let batchSize = batch.GetBatchSize()
                for i in 0..batchSize-1 do
                    untrackMessage { messageId with Type = Batch(%i, batch) }
                stats.IncrementNumAcksSent(batchSize)
            interceptors.OnAcknowledge(this, messageId, null)
            deadLettersProcessor.RemoveMessage messageId
        | AckType.Cumulative ->
            interceptors.OnAcknowledgeCumulative(this, messageId, null)
            backgroundTask {
                let! count = untrackMessagesTill messageId
                stats.IncrementNumAcksSent(count)
            } |> ignore

        acksGroupingTracker.AddAcknowledgment(messageId, ackType, properties)

    let ackOrTrack msgId autoAck =
        if autoAck then
            Log.Logger.LogInformation("{0} Removing chunk message-id {1}", prefix, msgId)
            sendAcknowledge msgId Individual EmptyProperties
        else
            trackMessage msgId

    let chunkedMessageTracker = ChunkedMessageTracker(prefix, consumerConfig.MaxPendingChunkedMessage,
                                                      consumerConfig.AutoAckOldestChunkedMessageOnQueueFull,
                                                      consumerConfig.ExpireTimeOfIncompleteChunkedMessage,
                                                      ackOrTrack)

    let markAckForBatchMessage (msgId: MessageId) ((batchIndex, batchAcker): BatchDetails) ackType properties =
        let isAllMsgsAcked =
            match ackType with
            | Individual ->
                batchAcker.AckIndividual(batchIndex)
            | AckType.Cumulative ->
                batchAcker.AckCumulative(batchIndex)
        let outstandingAcks = batchAcker.GetOutstandingAcks()
        let batchSize = batchAcker.GetBatchSize()
        if isAllMsgsAcked then
            if Log.Logger.IsEnabled LogLevel.Debug then
                Log.Logger.LogDebug("{0} can ack message acktype {1}, cardinality {2}, length {3}",
                    prefix, ackType, outstandingAcks, batchSize)
            true
        else
            match ackType with
            | AckType.Cumulative ->
                if not batchAcker.PrevBatchCumulativelyAcked then
                    sendAcknowledge msgId.PrevBatchMessageId ackType properties
                    Log.Logger.LogDebug("{0} update PrevBatchCumulativelyAcked", prefix)
                    batchAcker.PrevBatchCumulativelyAcked <- true
                interceptors.OnAcknowledgeCumulative(this, msgId, null)
            | Individual ->
                interceptors.OnAcknowledge(this, msgId, null)
            if Log.Logger.IsEnabled LogLevel.Debug then
                Log.Logger.LogDebug("{0} cannot ack message acktype {1}, cardinality {2}, length {3}",
                    prefix, ackType, outstandingAcks, batchSize)
            false

    let notifyInterceptorsOfTxnAck ackType (messageId: MessageId) (ex: exn) =
        match ackType with
        | Individual -> interceptors.OnAcknowledge(this, messageId, ex)
        | AckType.Cumulative -> interceptors.OnAcknowledgeCumulative(this, messageId, ex)

    let doTransactionAcknowledgeForResponse ackType properties txnId tcs (messageId: MessageId) =
        match connectionHandler.ConnectionState with
        | Ready clientCnx ->
            let requestId = Generators.getNextRequestId()
            let command =
                match messageId.Type with
                | Batch (batchIndex, batchAcker) ->
                    let key = struct(messageId.LedgerId, messageId.EntryId)
                    let acker =
                        match batchAckers.TryGetValue(key) with
                        | true, sharedAcker -> sharedAcker
                        | false, _ ->
                            batchAckers[key] <- batchAcker
                            batchAcker
                    let ackSet =
                        match ackType with
                        | Cumulative ->
                            acker.AckCumulative(batchIndex) |> ignore
                            let bitSet = BitArray(acker.GetBatchSize(), true)
                            for i in 0 .. %batchIndex do
                                bitSet[i] <- false
                            bitSet
                        | Individual ->
                            let bitSet = BitArray(acker.GetBatchSize(), true)
                            bitSet[%batchIndex] <- false
                            bitSet
                    let allBitsAreZero =
                        let mutable result = true
                        let mutable i = 0
                        while result && i < ackSet.Length do
                            result <- not ackSet[i]
                            i <- i + 1
                        result
                    let adjustedSet =
                        if allBitsAreZero then
                            // hack to conform Java
                            [||]
                        else
                            ackSet |> toLongArray
                    Commands.newAck consumerId messageId.LedgerId messageId.EntryId ackType properties adjustedSet
                            None (Some txnId) (Some requestId) (acker.GetBatchSize() |> Some)
                | _ ->
                    Commands.newAck consumerId messageId.LedgerId messageId.EntryId ackType properties null
                            None (Some txnId) (Some requestId) None
            ackRequests.Add(requestId, (messageId, ackType, txnId, tcs, clientCnx))
            match ackType with
            | Individual -> unAckedMessageTracker.Remove(messageId)
            | AckType.Cumulative -> unAckedMessageTracker.RemoveMessagesTill(messageId) |> ignore
            clientCnx.SendAndForget(command)
        | _ ->
            Log.Logger.LogWarning("{0} not ready, can't do transactionAcknowledge. State: {1}",
                                  prefix, connectionHandler.ConnectionState)
            let ex = NotConnectedException("TransactionAcknowledge failed")
            notifyInterceptorsOfTxnAck ackType messageId ex
            tcs.SetException(ex)

    let trySendAcknowledge ackType properties (txnOption: (Transaction * TaskCompletionSource<unit>) option) (messageId: MessageId) =
        match txnOption with
        | Some (txn, tcs) ->
            doTransactionAcknowledgeForResponse ackType properties txn.Id tcs messageId
        | None ->
            match messageId.Type with
            | Batch batchDetails ->
                let struct(batchIndex, batchAcker) = batchDetails
                let key = struct(messageId.LedgerId, messageId.EntryId)
                let acker =
                    match batchAckers.TryGetValue(key) with
                    | true, sharedAcker -> sharedAcker
                    | false, _ ->
                        batchAckers[key] <- batchAcker
                        batchAcker
                if not (markAckForBatchMessage messageId struct(batchIndex, acker) ackType properties) then
                    if consumerConfig.BatchIndexAcknowledgmentEnabled then
                        acksGroupingTracker.AddBatchIndexAcknowledgment(messageId, ackType, properties)
                else
                    batchAckers.Remove(key) |> ignore
                    sendAcknowledge messageId ackType properties
                    if Log.Logger.IsEnabled LogLevel.Debug then
                        Log.Logger.LogDebug("{0} acknowledged message - {1}, acktype {2}", prefix, messageId, ackType)
            | _ ->
                sendAcknowledge messageId ackType properties
                if Log.Logger.IsEnabled LogLevel.Debug then
                    Log.Logger.LogDebug("{0} acknowledged message - {1}, acktype {2}", prefix, messageId, ackType)

    let isPriorEntryIndex idx =
        match startMessageId with
        | None -> false
        | Some startMsgId ->
            if consumerConfig.ResetIncludeHead then
                idx < startMsgId.EntryId
            else
                idx <= startMsgId.EntryId

    let isPriorBatchIndex idx =
        match startMessageId with
        | None -> false
        | Some startMsgId ->
            match startMsgId.Type with
            | MessageIdType.Single -> false
            | Batch (batchIndex, _) ->
                if consumerConfig.ResetIncludeHead then
                    idx < batchIndex
                else
                    idx <= batchIndex

    let isSameEntry (msgId: MessageId) =
        match startMessageId with
        | None ->
            false
        | Some startMsgId ->
                startMsgId.LedgerId = msgId.LedgerId
                && startMsgId.EntryId = msgId.EntryId

    let getSchemaVersionBytes (schemaVersion: SchemaVersion option) =
        schemaVersion
        |> Option.map _.Bytes
        |> Option.defaultValue null

    let clearDeadLetters() = deadLettersProcessor.ClearMessages()

    let failAckRequest (messageId: MessageId) ackType (tcs: TaskCompletionSource<unit>) (ex: exn) =
        stats.IncrementNumAcksFailed()
        notifyInterceptorsOfTxnAck ackType messageId ex
        tcs.TrySetException(ex) |> ignore

    let failAckRequests (ex: exn) =
        for KeyValue(_, (messageId, ackType, _, tcs, _)) in ackRequests do
            failAckRequest messageId ackType tcs ex
        ackRequests.Clear()

    // The receipt of an acknowledgement can only arrive on the connection it was sent on, so once that connection is
    // closed nothing completes the request any more.
    let failAckRequestsOf (clientCnx: ClientCnx) =
        let sentOnConnection =
            ackRequests
            |> Seq.filter (fun (KeyValue(_, (_, _, _, _, cnx))) -> cnx = clientCnx)
            |> Seq.toArray
        for KeyValue(reqId, (messageId, ackType, _, tcs, _)) in sentOnConnection do
            ackRequests.Remove(reqId) |> ignore
            failAckRequest messageId ackType tcs (ConnectException "Disconnected.")

    let clearAckRequests() =
        failAckRequests (MessageAcknowledgeException "Consumer was closed")

    let getNewIndividualMsgIdWithPartition messageId =
        { messageId with Type = MessageIdType.Single; Partition = partitionIndex; TopicName = topicName.CompleteTopicName }

    let processPossibleToDLQ (messageId : MessageId) =
        let acknowledge = trySendAcknowledge Individual EmptyProperties None
        backgroundTask {
            try
                return! deadLettersProcessor.ProcessMessage(messageId, acknowledge)
            with Flatten ex ->
                Log.Logger.LogError(ex, "Failed to send DLQ message to {0} for message id {1}",
                                    deadLettersProcessor.TopicName, messageId)
                return falseTask
        }

    let getRedeliveryMessageIdData ids =

        backgroundTask {
            let isDeadTasks = ResizeArray()
            for messageId in ids do
                let! isDeadTask = processPossibleToDLQ messageId
                isDeadTasks.Add (messageId, isDeadTask)
            let! results =
                isDeadTasks
                |> Seq.map(fun (messageId, isDeadTask) ->
                        backgroundTask {
                            let! isDead = isDeadTask
                            return
                                if isDead then
                                    None
                                else
                                    MessageIdData(
                                        Partition = messageId.Partition,
                                        ledgerId = uint64 %messageId.LedgerId,
                                        entryId = uint64 %messageId.EntryId)
                                    |> Some
                        }
                    )
                |> Task.WhenAll
            return
                results
                |> Array.choose id
        }

    let enqueueMessage (msg: Message<'T>) =
        incomingMessagesSize <- incomingMessagesSize + msg.Data.LongLength
        incomingMessages.Enqueue(msg)

    let dequeueMessage() =
        let msg = incomingMessages.Dequeue()
        incomingMessagesSize <- incomingMessagesSize - msg.Data.LongLength
        msg

    let hasEnoughMessagesForBatchReceive() =
        hasEnoughMessagesForBatchReceive consumerConfig.BatchReceivePolicy incomingMessages.Count incomingMessagesSize

    /// Record the event that one message has been processed by the application.
    /// Periodically, it sends a Flow command to notify the broker that it can push more messages
    let messageProcessed (msg: Message<'T>) =
        lastDequeuedMessageId <- msg.MessageId
        if consumerConfig.ReceiverQueueSize > 0 then
            //don't increase for zero queue consumer
            increaseAvailablePermits 1
        stats.UpdateNumMsgsReceived(msg.Data.Length)
        trackMessage msg.MessageId

    let replyWithBatch (channel: TaskCompletionSource<Messages<'T>>) =
        let messages = Messages(consumerConfig.BatchReceivePolicy.MaxNumMessages, consumerConfig.BatchReceivePolicy.MaxNumBytes)
        let mutable shouldContinue = true
        while shouldContinue && incomingMessages.Count > 0 do
            let msgPeeked = incomingMessages.Peek()
            if messages.CanAdd(msgPeeked) then
                let msg = dequeueMessage()
                messageProcessed msg
                messages.Add(interceptors.BeforeConsume(this, msg))
            else
                shouldContinue <- false
        Log.Logger.LogDebug("{0} BatchFormed with size {1} and count {2}", prefix, messages.Size, messages.Count)
        channel.SetResult messages

    let removeExpiredMessagesFromQueue (msgIds: RedeliverSet) =
        if incomingMessages.Count > 0 then
            let peek = incomingMessages.Peek()
            if msgIds.Contains peek.MessageId then
                // try not to remove elements that are added while we remove
                let mutable finish = false
                let mutable messagesFromQueue = 0
                while not finish && incomingMessages.Count > 0 do
                    let message = dequeueMessage()
                    messagesFromQueue <- messagesFromQueue + 1
                    if msgIds.Contains(message.MessageId) |> not then
                        msgIds.Add(message.MessageId) |> ignore
                        finish <- true
                messagesFromQueue
            else
                // first message is not expired, then no message is expired in queue.
                0
        else
            0

    let replyWithMessage (channel: TaskCompletionSource<Message<'T>>) message =
        messageProcessed message
        let interceptMsg = interceptors.BeforeConsume(this, message)
        channel.SetResult interceptMsg

    let failWaiters (ex: exn) =
        while waiters.Count > 0 do
            let waitingChannel = waiters |> dequeueWaiter
            waitingChannel.TrySetException ex |> ignore
        while batchWaiters.Count > 0 do
            let batchWaitingChannel = batchWaiters |> dequeueBatchWaiter
            batchWaitingChannel.TrySetException ex |> ignore

    let failSeekTask () =
        match duringSeek with
        | Some (_, channel) ->
            channel.TrySetException(AlreadyClosedException "Consumer is already closed") |> ignore
            duringSeek <- None
        | _ -> ()

    // the part of closing that is safe outside the mailbox, and more than once
    let releaseResources() =
        unAckedMessageTracker.Close()
        acksGroupingTracker.Close()
        negativeAcksTracker.Close()
        connectionHandler.Close()
        interceptors.Close()
        statTimer.Stop()
        chunkTimer.Stop()
        batchAckers.Clear()
        cleanup(this)

    let closeConsumerTasks() =
        failSeekTask()
        clearDeadLetters()
        clearAckRequests()
        releaseResources()

    let mutable stopped = false

    let stopConsumer () =
        stopped <- true
        closeConsumerTasks()
        // a failed consumer passes on why it stopped, e.g. to a multi-topic parent
        failWaiters <| AlreadyClosedException("Consumer is already closed", connectionHandler.FailureCause)
        Log.Logger.LogInformation("{0} stopped", prefix)

    // As in the Java client, closing takes no longer than its request to the broker can take to time out. Here that
    // is up to twice the operation timeout, as a request is failed by the first timer tick after its timeout. The
    // mailbox closes the consumer, so if the consumer is not closed by then, the mailbox has not got to it: it waits
    // for something that doesn't end, or it has stopped without answering.
    let closeTimeout = clientConfig.OperationTimeout + clientConfig.OperationTimeout

    // Closes what can be closed without the mailbox. The queues, the waiters and the pending requests are its own,
    // and it deals with them if it ever gets to the Close it was sent.
    let closeWithoutMailbox () =
        Log.Logger.LogError("{0} did not close within {1}, closing it without its mailbox", prefix, closeTimeout)
        let previousState = connectionHandler.ConnectionState
        connectionHandler.Closed()
        let connection =
            match previousState with
            | Ready clientCnx -> Some clientCnx
            // the mailbox has begun to close on this connection, and may not have got to telling the broker
            | Closing -> Volatile.Read(&closingConnection)
            | _ -> None
        match connection with
        | Some clientCnx ->
            // the broker would otherwise keep sending messages to a consumer that nobody reads
            clientCnx.RemoveConsumer consumerId
            let requestId = Generators.getNextRequestId()
            let payload = Commands.newCloseConsumer consumerId requestId
            backgroundTask {
                try
                    // A request gets its timeout when the connection sends it. A connection that doesn't get to
                    // sending it, because an earlier write doesn't end, would leave this waiting.
                    let! response = (clientCnx.SendAndWaitForReply requestId payload).WaitAsync(closeTimeout)
                    response |> PulsarResponseType.GetEmpty
                with Flatten ex ->
                    // As after a failed recovery: the consumer is off its connection, so the broker only lets go
                    // of it with the connection. An exclusive subscription would stay taken otherwise.
                    Log.Logger.LogWarning(ex, "{0} failed to close consumer at the broker, closing its connection", prefix)
                    clientCnx.Dispose()
            } |> ignore
        | None ->
            ()
        releaseResources()

    let isInvalidConsumerEpoch = isInvalidConsumerEpoch consumerConfig.SubscriptionType
    let isConsumerEpochSupported = isConsumerEpochSupported consumerConfig.SubscriptionType

    let decryptMessage (rawMessage:RawMessage) =
        if rawMessage.Metadata.EncryptionKeys.Length = 0 then
            Ok rawMessage
        else
            try
                match consumerConfig.MessageDecryptor with
                | Some msgCrypto ->
                    let encryptionKeys = rawMessage.Metadata.EncryptionKeys
                    let encMsg = EncryptedMessage(rawMessage.Payload.ToArray(), encryptionKeys,
                                                  rawMessage.Metadata.EncryptionAlgo, rawMessage.Metadata.EncryptionParam)
                    let decryptPayload = msgCrypto.Decrypt(encMsg)
                    rawMessage.Payload.Dispose()
                    { rawMessage with Payload = new MemoryStream(decryptPayload) } |> Ok
                | None ->
                    raise <| CryptoException "Message is encrypted, but no encryption configured"
            with ex ->
                Log.Logger.LogWarning(ex, "{0} Decryption exception {1}", prefix, rawMessage.MessageId)
                Error ex

    let decompressMessage (rawMessage: RawMessage) isChunked =
        if isChunked then
            Ok rawMessage
        else
            try
                let compressionCodec = rawMessage.Metadata.CompressionType |> CompressionCodec.get
                let uncompressedPayload = compressionCodec.Decode(rawMessage.Metadata.UncompressedMessageSize, rawMessage.Payload)
                Ok { rawMessage with Payload = uncompressedPayload }
            with ex ->
                Log.Logger.LogError(ex, "{0} Decompression exception {1}", prefix, rawMessage.MessageId)
                Error ex

    let discardCorruptedMessage (msgId: MessageId) (clientCnx: ClientCnx) permits err =
        increaseAvailablePermits permits
        backgroundTask {
            let command = Commands.newAck consumerId msgId.LedgerId msgId.EntryId Individual
                            EmptyProperties null (Some err) None None None
            let! discardResult = clientCnx.Send command
            if discardResult then
                Log.Logger.LogInformation("{0} Message {1} was discarded due to {2}", prefix, msgId, err)
            else
                Log.Logger.LogWarning("{0} Unable to discard {1} due to {2}", prefix, msgId, err)
            stats.IncrementNumReceiveFailed()
        }

    // the decode function depends only on the schema instance, and MultiVersionSchemaInfoProvider hands out
    // one cached instance per schema version, so build it once per schema instead of once per message
    let defaultDecodeFunction = KeyValueProcessor.GetDecodeFunction schema
    let specificDecodeFunctions = ConditionalWeakTable<ISchema<'T>, string -> byte[] -> 'T>()
    let createDecodeFunction =
        ConditionalWeakTable<ISchema<'T>, string -> byte[] -> 'T>.CreateValueCallback(
            fun messageSchema -> KeyValueProcessor.GetDecodeFunction messageSchema)

    let getMessageDecodeFunction (messageSchema: ISchema<'T>) =
        if obj.ReferenceEquals(messageSchema, schema) then
            defaultDecodeFunction
        else
            specificDecodeFunctions.GetValue(messageSchema, createDecodeFunction)

    let getSchemaAndDecodeFunction (metadata: Metadata) =
        backgroundTask {
            if metadata.SchemaVersion.IsNone || schemaProvider.IsNone then
                return struct (defaultDecodeFunction, schema)
            else
                let schemaVersion = metadata.SchemaVersion.Value
                try
                    let! specificSchemaOption = schemaProvider.Value.GetSchemaByVersion(schema, schemaVersion)
                    // without a schema for this version we still decode with the consumer's schema,
                    // so that is also the schema the message was read with
                    let messageSchema = specificSchemaOption |> Option.defaultValue schema
                    return struct (getMessageDecodeFunction messageSchema, messageSchema)
                with Flatten ex ->
                    Log.Logger.LogError(ex, "{0} Couldn't get schema by version", prefix)
                    return struct ((fun _ _ -> raise <| SchemaSerializationException ex.Message), schema)
        }

    let processMessageChunk clientCnx (rawMessage: RawMessage) msgId =
        backgroundTask {
            match chunkedMessageTracker.GetContext(rawMessage.Metadata) with
            | Ok chunkedContext ->
                match chunkedMessageTracker.MessageReceived(rawMessage, msgId, chunkedContext) with
                | Ok(Some payloadAndMessageId) ->
                    return Some payloadAndMessageId
                | Ok None ->
                    increaseAvailablePermits 1
                    return None
                | Error (ex, chunkMessageIds) ->
                    Log.Logger.LogError(ex, "{0} Decompression exception for chunked message {1}", prefix, msgId)
                    for index = 0 to chunkMessageIds.Length - 2 do
                        if box chunkMessageIds[index] |> isNull |> not then
                            sendAcknowledge chunkMessageIds[index] Individual EmptyProperties
                    do! discardCorruptedMessage msgId clientCnx 1 CommandAck.ValidationError.DecompressionError
                    return None
            | Error error ->
                // discard message if chunk is out-of-order
                Log.Logger.LogWarning("{0} {1} msgId = {2}", prefix, error, rawMessage.MessageId)
                increaseAvailablePermits 1
                let publishDateTime = convertToDateTime %rawMessage.Metadata.PublishTime
                if consumerConfig.ExpireTimeOfIncompleteChunkedMessage > TimeSpan.Zero &&
                    DateTime.UtcNow > publishDateTime.Add(consumerConfig.ExpireTimeOfIncompleteChunkedMessage) then
                    sendAcknowledge rawMessage.MessageId Individual EmptyProperties
                else
                    trackMessage rawMessage.MessageId
                return None
        }

    let createMessage (rawMessage: RawMessage) (decoder: struct ((string -> byte[] -> 'T) * ISchema<'T>))
                      isMessageUndecryptable messageId (payload: byte[]) (msgKey: string) hasBase64EncodedKey
                      properties sequenceId orderingKey eventTime nullValue =
        let struct (schemaDecodeFunction, readerSchema) = decoder
        let getValue () =
            if nullValue then
                Unchecked.defaultof<'T>
            else
                schemaDecodeFunction msgKey payload
        Message(
            messageId,
            payload,
            %msgKey,
            hasBase64EncodedKey,
            properties,
            EncryptionContext.FromMetadata(rawMessage.Metadata, isEncrypted = isMessageUndecryptable),
            getSchemaVersionBytes rawMessage.Metadata.SchemaVersion,
            sequenceId,
            orderingKey,
            rawMessage.Metadata.PublishTime,
            eventTime,
            rawMessage.RedeliveryCount,
            rawMessage.Metadata.ReplicatedFrom,
            rawMessage.Metadata.ProducerName,
            rawMessage.ConsumerEpoch,
            readerSchema,
            getValue
        )

    let handleSingleMessagePayload (rawMessage: RawMessage) msgId payload hasWaitingChannel hasWaitingBatchChannel
                                   isMessageUndecryptable decoder =
        if duringSeek.IsSome || (isSameEntry(rawMessage.MessageId) && isPriorEntryIndex(rawMessage.MessageId.EntryId)) then
            // We need to discard entries that were prior to startMessageId
            Log.Logger.LogInformation("{0} Ignoring message from before the startMessageId: {1}", prefix, startMessageId)
            increaseAvailablePermits 1
        else
            let message = createMessage rawMessage decoder isMessageUndecryptable msgId payload
                              rawMessage.MessageKey rawMessage.IsKeyBase64Encoded rawMessage.Properties
                              rawMessage.Metadata.SequenceId rawMessage.Metadata.OrderingKey
                              rawMessage.Metadata.EventTime rawMessage.Metadata.NullValue
            if (rawMessage.RedeliveryCount >= deadLettersProcessor.MaxRedeliveryCount) then
                deadLettersProcessor.AddMessage(message.MessageId, message)
            if hasWaitingChannel then
                let waitingChannel = waiters |> dequeueWaiter
                if (incomingMessages.Count = 0) then
                    replyWithMessage waitingChannel message
                else
                    enqueueMessage message
                    replyWithMessage waitingChannel <| dequeueMessage()
            else
                enqueueMessage message
                if hasWaitingBatchChannel && hasEnoughMessagesForBatchReceive() then
                    let ch = batchWaiters |> dequeueBatchWaiter
                    replyWithBatch ch

    let handleMessagePayload clientCnx (rawMessage: RawMessage) msgId hasWaitingChannel hasWaitingBatchChannel
                                isMessageUndecryptable isChunkedMessage decoder =
        backgroundTask {
            if isMessageUndecryptable || (rawMessage.Metadata.NumMessages = 1 && not rawMessage.Metadata.HasNumMessagesInBatch) then
                // right now, chunked messages are only supported by non-shared subscription
                if isChunkedMessage then
                    let! chunkResult = processMessageChunk clientCnx rawMessage msgId
                    match chunkResult with
                    | Some (chunkedPayload, msgIdWithChunk) ->
                        handleSingleMessagePayload rawMessage msgIdWithChunk chunkedPayload hasWaitingChannel
                            hasWaitingBatchChannel isMessageUndecryptable decoder
                    | None ->
                        ()
                else
                    let bytes = rawMessage.Payload.ToArray()
                    handleSingleMessagePayload rawMessage msgId bytes hasWaitingChannel hasWaitingBatchChannel
                        isMessageUndecryptable decoder
            elif rawMessage.Metadata.NumMessages > 0 then
                // handle batch message enqueuing; uncompressed payload has all messages in batch
                let queuedBefore = incomingMessages.Count
                let batchResult =
                    wrapException (fun () -> this.ReceiveIndividualMessagesFromBatch rawMessage decoder isMessageUndecryptable)
                // items queued before a failure are still delivered, so count them before a waiter dequeues them
                let queuedFromBatch = incomingMessages.Count - queuedBefore
                // try respond to channel
                if hasWaitingChannel && incomingMessages.Count > 0 then
                    let waitingChannel = waiters |> dequeueWaiter
                    replyWithMessage waitingChannel <| dequeueMessage()
                elif hasWaitingBatchChannel && hasEnoughMessagesForBatchReceive() then
                    let ch = batchWaiters |> dequeueBatchWaiter
                    replyWithBatch ch
                match batchResult with
                | Ok () -> ()
                | Error ex ->
                    Log.Logger.LogError(ex, "{0} Batch reading exception {1}", prefix, msgId)
                    // the queued items return their permits when consumed
                    do! discardCorruptedMessage msgId clientCnx (rawMessage.Metadata.NumMessages - queuedFromBatch)
                            CommandAck.ValidationError.BatchDeSerializeError
            else
                Log.Logger.LogWarning("{0} Received message with nonpositive numMessages: {1}", prefix, rawMessage.Metadata.NumMessages)
        }

    let receive (receiveCallback: ReceiveCallback<'T>) =
        Log.Logger.LogDebug("{0} Receive", prefix)
        let cancellationToken = receiveCallback.CancellationToken
        let channel = receiveCallback.MessageChannel
        if cancellationToken.IsCancellationRequested then
            channel.SetCanceled()
        else
            if incomingMessages.Count > 0 then
                replyWithMessage channel <| dequeueMessage()
            else
                let mutable synchronouslyCanceled = false
                let tokenRegistration =
                    if cancellationToken.CanBeCanceled then
                        let mutable cancellationTokenRegistration = None
                        cancellationTokenRegistration <-
                            cancellationToken.Register((fun () ->
                                Log.Logger.LogDebug("{0} receive cancelled", prefix)
                                match cancellationTokenRegistration with
                                | None -> synchronouslyCanceled <- true
                                | Some _ ->  post this.Mb (CancelWaiter(cancellationTokenRegistration, channel))
                            ), false) |> Some
                        cancellationTokenRegistration
                    else
                        None
                if synchronouslyCanceled then
                    channel.SetCanceled()
                    tokenRegistration |> Option.iter _.Dispose()
                else
                    waiters.AddLast(struct(tokenRegistration, channel)) |> ignore
                    Log.Logger.LogDebug("{0} Receive waiting", prefix)

    let batchReceive (receiveCallbacks: ReceiveCallbacks<'T>) =
        Log.Logger.LogDebug("{0} BatchReceive", prefix)
        let cancellationToken = receiveCallbacks.CancellationToken
        let channel = receiveCallbacks.MessagesChannel
        if cancellationToken.IsCancellationRequested then
            channel.SetCanceled()
        else
            if batchWaiters.Count = 0 && hasEnoughMessagesForBatchReceive() then
                replyWithBatch channel
            else
                let batchCts = new CancellationTokenSource()
                let mutable synchronouslyCanceled = false
                let tokenRegistration =
                    if cancellationToken.CanBeCanceled then
                        let mutable cancellationTokenRegistration = None
                        cancellationTokenRegistration <-
                            cancellationToken.Register((fun () ->
                                Log.Logger.LogDebug("{0} batch receive cancelled", prefix)
                                match cancellationTokenRegistration with
                                | None -> synchronouslyCanceled <- true
                                | Some _ -> post this.Mb (CancelBatchWaiter(batchCts, cancellationTokenRegistration, channel))
                            ), false) |> Some
                        cancellationTokenRegistration
                    else
                        None
                if synchronouslyCanceled then
                    channel.SetCanceled()
                    tokenRegistration |> Option.iter _.Dispose()
                    batchCts.Dispose()
                else
                    batchWaiters.AddLast(struct(batchCts, tokenRegistration, channel)) |> ignore
                    asyncDelay
                        consumerConfig.BatchReceivePolicy.Timeout
                        (fun () ->
                            if not batchCts.IsCancellationRequested then
                                post this.Mb SendBatchByTimeout
                            else
                                batchCts.Dispose())
                    Log.Logger.LogDebug("{0} BatchReceive waiting", prefix)

    let consumerOperations = {
        MessageReceived = fun rawMessage -> post this.Mb (MessageReceived rawMessage)
        ReachedEndOfTheTopic = fun () -> post this.Mb ReachedEndOfTheTopic
        ActiveConsumerChanged = fun isActive -> post this.Mb (ActiveConsumerChanged isActive)
        ConnectionClosed = fun clientCnx -> post this.Mb (ConnectionClosed clientCnx)
        AckError = fun (reqId, ex) -> post this.Mb (AckError(reqId, ex))
        AckReceipt = fun reqId -> post this.Mb (AckReceipt(reqId))
    }

    let mb = Channel.CreateUnbounded<ConsumerMessage<'T>>(UnboundedChannelOptions(SingleReader = true, AllowSynchronousContinuations = true))
    let recoveryBacklog = Queue<ConsumerMessage<'T>>()
    let mutable currentMessage : ConsumerMessage<'T> option = None

    let replyFromStoppedMailbox (ex: exn) (msg: ConsumerMessage<'T>) =
        match msg with
        | Receive receiveCallback ->
            receiveCallback.MessageChannel.TrySetException ex |> ignore
        | BatchReceive receiveCallbacks ->
            receiveCallbacks.MessagesChannel.TrySetException ex |> ignore
        | Acknowledge (struct(_, _, Some (_, channel))) ->
            channel.TrySetException ex |> ignore
        | RedeliverAllUnacknowledged (Some channel) ->
            channel.TrySetException ex |> ignore
        | SeekAsync (_, channel) ->
            channel.TrySetException ex |> ignore
        | HasMessageAvailable channel ->
            channel.TrySetException ex |> ignore
        | GetStats channel ->
            channel.TrySetException ex |> ignore
        | ReconsumeLater (_, _, _, channel) ->
            channel.TrySetException ex |> ignore
        | ClearIncomingMessagesAndGetMessageNumber channel ->
            channel.TrySetException ex |> ignore
        | Unsubscribe channel ->
            channel.TrySetException ex |> ignore
        | Close channel ->
            // the consumer is stopped before this runs, so there is nothing left to close
            channel.TrySetResult() |> ignore
        | CancelWaiter (struct (_, channel)) ->
            channel.TrySetCanceled() |> ignore
        | CancelBatchWaiter (struct (_, _, channel)) ->
            channel.TrySetCanceled() |> ignore
        | MessageReceived (rawMessage, _) ->
            // these payloads come from the pool and are otherwise discarded with the message
            rawMessage.Payload.Dispose()
        | _ ->
            ()

    let stoppedMailboxException () =
        match connectionHandler.ConnectionState with
        | Closing | Closed | Terminated -> AlreadyClosedException(prefix + " already closed") :> exn
        | _ -> NotConnectedException(prefix + " not connected", connectionHandler.FailureCause) :> exn

    let failRecoveryBacklog (ex: exn) =
        while recoveryBacklog.Count > 0 do
            try
                recoveryBacklog.Dequeue()
                |> replyFromStoppedMailbox ex
            with replyEx ->
                Log.Logger.LogWarning(replyEx, "{0} failed to reply to a request retained during recovery", prefix)

    let failMailbox (ex: exn) =
        Log.Logger.LogCritical(ex, "{0} mailbox failure", prefix)
        try
            match connectionHandler.ConnectionState with
            | Ready clientCnx ->
                // Register the close reply without blocking local cleanup on the broker.
                let requestId = Generators.getNextRequestId()
                let payload = Commands.newCloseConsumer consumerId requestId
                backgroundTask {
                    try
                        try
                            let! response = clientCnx.SendAndWaitForReply requestId payload
                            response |> PulsarResponseType.GetEmpty
                        with Flatten closeEx ->
                            Log.Logger.LogWarning(closeEx, "{0} failed to close consumer at the broker after mailbox failure", prefix)
                    finally
                        clientCnx.RemoveConsumer consumerId
                } |> ignore
            | _ ->
                ()
        with closeEx ->
            Log.Logger.LogWarning(closeEx, "{0} failed to close consumer at the broker after mailbox failure", prefix)
        connectionHandler.Failed(ex)
        stopConsumer()
        try
            currentMessage |> Option.iter (replyFromStoppedMailbox ex)
        with currentEx ->
            Log.Logger.LogWarning(currentEx, "{0} failed to fail the in-flight request after mailbox failure", prefix)
        subscribeTsc.TrySetException(ex) |> ignore

    // requests posted after the mailbox exits would otherwise never be completed
    let drainStoppedMailbox () =
        backgroundTask {
            failRecoveryBacklog (stoppedMailboxException ())
            while true do
                let! msg = mb.Reader.ReadAsync()
                try
                    replyFromStoppedMailbox (stoppedMailboxException ()) msg
                with ex ->
                    Log.Logger.LogWarning(ex, "{0} failed to reply to a request after the mailbox stopped", prefix)
        } |> ignore

    let discardQueuedMessagesFromConnection (clientCnx: ClientCnx) =
        let mutable msg = Unchecked.defaultof<ConsumerMessage<'T>>
        while mb.Reader.TryRead(&msg) do
            match msg with
            | MessageReceived (rawMessage, receivedCnx) when obj.ReferenceEquals(receivedCnx, clientCnx) ->
                rawMessage.Payload.Dispose()
            | _ ->
                recoveryBacklog.Enqueue msg

    let clearReceiverQueueForRecovery (ex: exn) =
        let initialMsgId, seekChannel = clearReceiverQueue()
        seekChannel |> Option.iter (fun channel -> channel.TrySetException(ex) |> ignore)
        startMessageId <- initialMsgId

    let closeAfterInFlightClose () =
        backgroundTask {
            let previousState = connectionHandler.ConnectionState
            connectionHandler.Closing()
            match previousState with
            | Ready clientCnx ->
                try
                    do! (clientCnx.RemoveConsumerAndWait consumerId).WaitAsync(clientConfig.OperationTimeout)
                    let requestId = Generators.getNextRequestId()
                    let payload = Commands.newCloseConsumer consumerId requestId
                    let! response =
                        (clientCnx.SendAndWaitForReply requestId payload).WaitAsync(clientConfig.OperationTimeout)
                    response |> PulsarResponseType.GetEmpty
                with Flatten closeEx ->
                    Log.Logger.LogWarning(closeEx, "{0} failed to close consumer at the broker after a failed Close request", prefix)
                    clientCnx.Dispose()
            | _ ->
                ()
            connectionHandler.Closed()
            failAckRequests (AlreadyClosedException(prefix + " already closed"))
            stopConsumer()
            failRecoveryBacklog (stoppedMailboxException ())
            currentMessage
            |> Option.iter (replyFromStoppedMailbox (AlreadyClosedException(prefix + " already closed")))
        }

    let recoverMailboxFailure (ex: exn) =
        backgroundTask {
            match currentMessage with
            | Some (ConsumerMessage.Close _) ->
                do! closeAfterInFlightClose ()
            | _ ->
                mailboxRecoveriesSinceLastMessage <- mailboxRecoveriesSinceLastMessage + 1
                Log.Logger.LogError(ex,
                                    "{0} mailbox failed unexpectedly for topic {1}; recovering consumer (recovery {2} since last message)",
                                    prefix, topicName, mailboxRecoveriesSinceLastMessage)
                mailboxRecoveryInProgress <- true
                currentMessage |> Option.iter (replyFromStoppedMailbox ex)
                match connectionHandler.ConnectionState with
                | Ready clientCnx ->
                    clearReceiverQueueForRecovery ex
                    failAckRequests ex
                    let requestId = Generators.getNextRequestId()
                    try
                        do! (clientCnx.RemoveConsumerAndWait consumerId).WaitAsync(clientConfig.OperationTimeout)
                        let payload = Commands.newCloseConsumer consumerId requestId
                        let! response = clientCnx.SendAndWaitForReply requestId payload
                        response |> PulsarResponseType.GetEmpty
                        discardQueuedMessagesFromConnection clientCnx
                        connectionHandler.ReconnectLater ex
                    with Flatten closeEx ->
                        discardQueuedMessagesFromConnection clientCnx
                        Log.Logger.LogWarning(closeEx, "{0} failed to close consumer for topic {1} after mailbox failure; closing its connection",
                                              prefix, topicName)
                        clientCnx.Dispose()
                        // the connection no longer reports its closure to the removed consumer
                        connectionHandler.ConnectionClosed clientCnx
                | Connecting ->
                    clearReceiverQueueForRecovery ex
                    failAckRequests ex
                | Uninitialized ->
                    clearReceiverQueueForRecovery ex
                    failAckRequests ex
                    connectionHandler.GrabCnx()
                | _ ->
                    failRecoveryBacklog ex
                    failMailbox ex
                    drainStoppedMailbox()
        }

    let rec startMailboxLoop () =
        (backgroundTask {
        let mutable continueLoop = true
        while continueLoop do
            let! msg =
                if recoveryBacklog.Count > 0 then
                    ValueTask<ConsumerMessage<'T>>(recoveryBacklog.Dequeue())
                else
                    mb.Reader.ReadAsync()
            currentMessage <- Some msg
            match msg with
            | ConsumerMessage.ConnectionOpened ->

                match connectionHandler.ConnectionState with
                | Ready clientCnx ->
                    Log.Logger.LogInformation("{0} starting subscribe to topic {1}", prefix, topicName)
                    clientCnx.AddConsumer(consumerId, consumerOperations)
                    let requestId = Generators.getNextRequestId()
                    let initialMsgId, seekChannel = clearReceiverQueue()
                    startMessageId <- initialMsgId
                    clearDeadLetters()
                    let msgIdData =
                        if isDurable then
                            null
                        else
                            match startMessageId with
                            | None ->
                                Log.Logger.LogWarning("{0} Start messageId is missing", prefix)
                                null
                            | Some msgId ->
                                let data = MessageIdData(ledgerId = uint64 %msgId.LedgerId, entryId = uint64 %msgId.EntryId)
                                match msgId.Type with
                                | MessageIdType.Single ->
                                    ()
                                | Batch (index, _) ->
                                    data.BatchIndex <- %index
                                data
                    // startMessageRollbackDurationInSec should be considered only once when consumer connects to first time
                    let startMessageRollbackDuration =
                        if startMessageRollbackDuration > TimeSpan.Zero && startMessageId = initialStartMessageId then
                            startMessageRollbackDuration
                        else
                            TimeSpan.Zero
                    let payload =
                        Commands.newSubscribe
                            topicName.CompleteTopicName consumerConfig.SubscriptionName
                            consumerId requestId consumerName consumerConfig.SubscriptionType
                            consumerConfig.SubscriptionInitialPosition consumerConfig.ReadCompacted msgIdData isDurable
                            startMessageRollbackDuration createTopicIfDoesNotExist consumerConfig.KeySharedPolicy
                            schema.SchemaInfo consumerConfig.PriorityLevel consumerConfig.ReplicateSubscriptionState
                            currentConsumerEpoch
                    try
                        let! response = clientCnx.SendAndWaitForReply requestId payload
                        response |> PulsarResponseType.GetEmpty
                        this.ConsumerIsReconnectedToBroker()
                        if mailboxRecoveryInProgress then
                            mailboxRecoveryInProgress <- false
                        else
                            connectionHandler.ResetBackoff()
                        let initialFlowCount = consumerConfig.ReceiverQueueSize
                        subscribeTsc.TrySetResult() |> ignore
                        if initialFlowCount <> 0 then
                            increaseAvailablePermits initialFlowCount
                        seekChannel |> Option.iter (fun channel ->
                            if channel.TrySetResult() then
                                Log.Logger.LogInformation("{0} Seek has been completed", prefix)
                            else
                                Log.Logger.LogWarning("{0} Seek has been completed, but could not set result to channel", prefix)
                        )
                    with Flatten ex ->
                        clientCnx.RemoveConsumer consumerId
                        Log.Logger.LogError(ex, "{0} failed to subscribe to topic", prefix)
                        // As in the Java client: while it is being created, the consumer retries an error it can retry
                        // and fails on any other one. Once created, it keeps retrying unless its topic is gone.
                        match ex with
                        | _ when PulsarClientException.isRetriableError ex
                                && (Stopwatch.GetElapsedTime(createConsumerStartTime) < clientConfig.OperationTimeout) ->
                            connectionHandler.ReconnectLater ex
                        | _ when not subscribeTsc.Task.IsCompleted && not (PulsarClientException.isRetriableError ex) ->
                            // unable to create new consumer, fail operation
                            connectionHandler.Failed(ex)
                            subscribeTsc.SetException(ex)
                            stopConsumer()
                            continueLoop <- false
                        | _ when PulsarClientException.isUnrecoverableError ex ->
                            // The topic was deleted after the consumer was created, and we're
                            // not allowed to recreate the topic. This can happen in few cases:
                            //  * Regex consumer getting error after topic gets deleted
                            //  * Regular consumer after topic is manually delete and with
                            //    auto-topic-creation set to false
                            // No more retries are needed in this case. As in the Java client, pending receives
                            // fail with AlreadyClosedException, so a multi-topic parent stops reading this consumer.
                            Log.Logger.LogWarning("{0} Closed consumer because topic does not exist anymore. {1}", prefix, ex.Message)
                            connectionHandler.Failed(ex)
                            stopConsumer()
                            continueLoop <- false
                        | _ ->
                            // consumer was subscribed and connected, but we got some error, keep trying
                            connectionHandler.ReconnectLater ex
                | _ ->
                    Log.Logger.LogWarning("{0} connection opened but connection state is {1}", prefix, connectionHandler.ConnectionState)


            | ConsumerMessage.MessageReceived (rawMessage, clientCnx) ->

                let hasWaitingChannel = waiters.Count > 0
                let hasWaitingBatchChannel = batchWaiters.Count > 0
                let msgId = getNewIndividualMsgIdWithPartition rawMessage.MessageId
                if Log.Logger.IsEnabled LogLevel.Debug then
                    Log.Logger.LogDebug("{0} MessageReceived {1}, queueLength={2}, hasWaitingChannel={3},  hasWaitingBatchChannel={4}",
                        prefix, msgId, incomingMessages.Count, hasWaitingChannel, hasWaitingBatchChannel)
                if isInvalidConsumerEpoch rawMessage.ConsumerEpoch currentConsumerEpoch then
                    Log.Logger.LogWarning("{0} Consumer filter old epoch message {1}, messageConsumerEpoch={2}, consumerEpoch={3}",
                        prefix, msgId, rawMessage.ConsumerEpoch, currentConsumerEpoch)
                    rawMessage.Payload.Dispose()
                    increaseAvailablePermits rawMessage.Metadata.NumMessages
                elif rawMessage.CheckSumValid then
                    let! isDuplicate = acksGroupingTracker.IsDuplicate msgId
                    if isDuplicate |> not then
                        let! decoder = getSchemaAndDecodeFunction rawMessage.Metadata
                        let isChunked = rawMessage.Metadata.NumChunks > 1 && consumerConfig.SubscriptionType <> SubscriptionType.Shared
                        match decryptMessage rawMessage with
                        | Ok decryptedMessage ->
                            if decryptedMessage.Payload.Length <= clientCnx.MaxMessageSize then
                                match decompressMessage decryptedMessage isChunked with
                                | Ok decompressedMessage ->
                                    use _ = decompressedMessage.Payload
                                    do! handleMessagePayload clientCnx
                                            decompressedMessage msgId hasWaitingChannel hasWaitingBatchChannel false
                                            isChunked decoder
                                | Error _ ->
                                    decryptedMessage.Payload.Dispose()
                                    do! discardCorruptedMessage msgId clientCnx rawMessage.Metadata.NumMessages
                                            CommandAck.ValidationError.DecompressionError
                            else
                                decryptedMessage.Payload.Dispose()
                                do! discardCorruptedMessage msgId clientCnx rawMessage.Metadata.NumMessages
                                        CommandAck.ValidationError.UncompressedSizeCorruption
                        | Error _ ->
                            use _ = rawMessage.Payload
                            match consumerConfig.ConsumerCryptoFailureAction with
                            | ConsumerCryptoFailureAction.CONSUME ->
                                Log.Logger.LogWarning("{0} {1} Decryption failed. Consuming encrypted message.",
                                                        prefix, msgId)
                                do! handleMessagePayload clientCnx
                                        rawMessage msgId hasWaitingChannel hasWaitingBatchChannel true
                                        isChunked decoder
                            | ConsumerCryptoFailureAction.DISCARD ->
                                Log.Logger.LogWarning("{0} {1}. Decryption failed. Discarding encrypted message.",
                                                        prefix, msgId)
                                do! discardCorruptedMessage msgId clientCnx rawMessage.Metadata.NumMessages
                                        CommandAck.ValidationError.DecryptionError
                            | ConsumerCryptoFailureAction.FAIL ->
                                Log.Logger.LogError("{0} {1}. Decryption failed. Failing encrypted message.",
                                                        prefix, msgId)
                                unAckedMessageTracker.Add msgId
                            | _ ->
                                failwith "Unknown ConsumerCryptoFailureAction"
                    else
                        Log.Logger.LogWarning("{0} Ignoring message as it was already being acked earlier by same consumer {1}", prefix, msgId)
                        rawMessage.Payload.Dispose()
                        increaseAvailablePermits rawMessage.Metadata.NumMessages
                else
                    rawMessage.Payload.Dispose()
                    // the metadata of a message that failed its checksum cannot be trusted for the batch size
                    do! discardCorruptedMessage msgId clientCnx 1 CommandAck.ValidationError.ChecksumMismatch
                mailboxRecoveriesSinceLastMessage <- 0

            | ConsumerMessage.Receive receiveCallback ->

                receive receiveCallback

            | ConsumerMessage.Acknowledge (messageId, ackType, txnOption) ->

                if Log.Logger.IsEnabled LogLevel.Debug then
                    Log.Logger.LogDebug("{0} Acknowledge {1} {2} {3}", prefix, messageId, ackType, txnOption)
                trySendAcknowledge ackType EmptyProperties txnOption messageId

            | ConsumerMessage.BatchReceive receiveCallbacks ->

                batchReceive receiveCallbacks

            | ConsumerMessage.SendBatchByTimeout ->

                Log.Logger.LogDebug("{0} SendBatchByTimeout", prefix)
                if batchWaiters.Count > 0 then
                    let ch = batchWaiters |> dequeueBatchWaiter
                    replyWithBatch ch

            | ConsumerMessage.NegativeAcknowledge messageId ->

                Log.Logger.LogDebug("{0} NegativeAcknowledge {1}", prefix, messageId)
                negativeAcksTracker.Add(messageId) |> ignore
                // Ensure the message is not redelivered for ack-timeout, since we did receive an "ack"
                untrackMessage messageId

            | ConsumerMessage.CancelWaiter waiter ->

                if waiters.Remove waiter then
                    Log.Logger.LogDebug("{0} CancelWaiter, removed waiter", prefix)
                    let struct(ctrOpt, channel) = waiter
                    channel.SetCanceled()
                    ctrOpt |> Option.iter _.Dispose()
                else
                    Log.Logger.LogDebug("{0} CancelWaiter, no waiter found", prefix)

            | ConsumerMessage.CancelBatchWaiter batchWaiter ->

                if batchWaiters.Remove batchWaiter then
                    Log.Logger.LogDebug("{0} CancelBatchWaiter, removed waiter", prefix)
                    let struct(batchCts, ctrOpt, channel) = batchWaiter
                    batchCts.Cancel()
                    batchCts.Dispose()
                    channel.SetCanceled()
                    ctrOpt |> Option.iter _.Dispose()
                else
                    Log.Logger.LogDebug("{0} CancelBatchWaiter, no waiter found", prefix)

            | ConsumerMessage.AckReceipt reqId ->

                match ackRequests.TryGetValue(reqId) with
                | true, (msgId, ackType, txnId, tcs, _) ->
                    ackRequests.Remove(reqId) |> ignore
                    notifyInterceptorsOfTxnAck ackType msgId null
                    tcs.SetResult()
                    Log.Logger.LogDebug("{0} MessageId : {1} has ack receipt by TxnId : {2}", prefix, msgId, txnId)
                | _ ->
                    Log.Logger.LogInformation("{0} Ack request has been handled requestId : {1}", prefix, reqId)

            | ConsumerMessage.AckError (reqId, ex) ->

                match ackRequests.TryGetValue(reqId) with
                | true, (msgId, ackType, txnId, tcs, _) ->
                    ackRequests.Remove(reqId) |> ignore
                    stats.IncrementNumAcksFailed()
                    notifyInterceptorsOfTxnAck ackType msgId ex
                    tcs.SetException(ex)
                    Log.Logger.LogWarning("{0} MessageId : {1} has ack error by TxnId : {2}", prefix, msgId, txnId)
                | _ ->
                    Log.Logger.LogInformation("{0} Ack request has been handled requestId : {1}", prefix, reqId)

            | ConsumerMessage.RedeliverUnacknowledged messageIds ->

                Log.Logger.LogDebug("{0} RedeliverUnacknowledged", prefix)
                match consumerConfig.SubscriptionType with
                | SubscriptionType.Shared | SubscriptionType.KeyShared ->
                    match connectionHandler.ConnectionState with
                    | Ready clientCnx ->
                        let messagesFromQueue = removeExpiredMessagesFromQueue messageIds
                        let batches = messageIds |> Seq.chunkBySize MAX_REDELIVER_UNACKNOWLEDGED
                        for ids in batches do
                            do!
                                backgroundTask {
                                    let! messageIdData = getRedeliveryMessageIdData ids
                                    if messageIdData.Length > 0 then
                                        let command = Commands.newRedeliverUnacknowledgedMessages consumerId (Some messageIdData) None
                                        let! success = clientCnx.Send command
                                        if success then
                                            Log.Logger.LogDebug("{0} RedeliverAcknowledged complete", prefix)
                                        else
                                            Log.Logger.LogWarning("{0} RedeliverAcknowledged was not complete", prefix)
                                    else
                                        Log.Logger.LogDebug("{0} All messages were dead", prefix)
                                }
                        if messagesFromQueue > 0 then
                            increaseAvailablePermits messagesFromQueue
                    | _ ->
                        Log.Logger.LogWarning("{0} not connected, skipping send", prefix)
                | _ ->
                    post this.Mb (RedeliverAllUnacknowledged None)
                    Log.Logger.LogInformation("{0} We cannot redeliver single messages if subscription type is not Shared", prefix)

            | ConsumerMessage.RedeliverAllUnacknowledged channel ->

                Log.Logger.LogDebug("{0} RedeliverAllUnacknowledged", prefix)
                match connectionHandler.ConnectionState with
                | Ready clientCnx ->
                    // we should increase epoch every time, because MultiTopicsConsumerImpl also increase it,
                    // we need to keep both epochs the same
                    let epochToPass =
                        if isConsumerEpochSupported then
                            currentConsumerEpoch <- currentConsumerEpoch + %1UL
                            Some currentConsumerEpoch
                        else
                            None
                    let command = Commands.newRedeliverUnacknowledgedMessages consumerId None epochToPass
                    let! success = clientCnx.Send command
                    if success then
                        let currentSize = incomingMessages.Count
                        if currentSize > 0 then
                            incomingMessages.Clear()
                            increaseAvailablePermits currentSize
                            unAckedMessageTracker.Clear()
                        Log.Logger.LogDebug("{0} RedeliverAllUnacknowledged complete", prefix)
                    else
                        Log.Logger.LogWarning("{0} RedeliverAllUnacknowledged was not complete", prefix)
                | _ ->
                    Log.Logger.LogWarning("{0} not connected, skipping send", prefix)
                channel |> Option.map _.SetResult() |> ignore

            | ConsumerMessage.SeekAsync (seekData, channel) ->

                Log.Logger.LogDebug("{0} SeekAsync", prefix)
                match duringSeek with
                | Some _ ->
                    InvalidOperationException("Seek operation is already in progress")
                    |> channel.SetException
                    Log.Logger.LogWarning("{0} Rejecting SeekAsync {1} because another seek is still in progress", prefix, seekData)
                | _ ->
                    match connectionHandler.ConnectionState with
                    | Ready clientCnx ->
                        let requestId = Generators.getNextRequestId()
                        Log.Logger.LogInformation("{0} Seek subscription to {1}", prefix, seekData)
                        let payload, seekMessageId =
                            match seekData with
                            | SeekType.Timestamp timestamp ->
                                hasSoughtByTimestamp <- true
                                Commands.newSeekByTimestamp consumerId requestId timestamp, MessageId.Earliest
                            | SeekType.MessageId messageId ->
                                hasSoughtByTimestamp <- false
                                match messageId.ChunkMessageIds with
                                | Some chunkMessageIds when chunkMessageIds.Length >0 ->
                                        Commands.newSeekByMsgId consumerId requestId chunkMessageIds[0], chunkMessageIds[0]
                                | _ -> Commands.newSeekByMsgId consumerId requestId messageId, messageId
                        let originSeekMessageId = duringSeek
                        duringSeek <- Some (seekMessageId, channel)
                        try
                            let! response = clientCnx.SendAndWaitForReply requestId payload
                            response |> PulsarResponseType.GetEmpty
                            lastDequeuedMessageId <- MessageId.Earliest
                            acksGroupingTracker.FlushAndClean()
                            unAckedMessageTracker.Clear()
                            incomingMessages.Clear()
                            if isConsumerEpochSupported then
                                currentConsumerEpoch <- currentConsumerEpoch + %1UL
                            incomingMessagesSize <- 0L
                            Log.Logger.LogDebug("{0} Seek to {1} command has been sent", prefix, seekData)
                        with Flatten ex ->
                            // re-set duringSeek and seekMessageId if seek failed
                            duringSeek <- originSeekMessageId
                            Log.Logger.LogError(ex, "{0} Failed to reset subscription to {1}", prefix, seekData)
                            channel.SetException ex
                    | _ ->
                        NotConnectedException "Not connected to broker" |> channel.SetException
                        Log.Logger.LogError("{0} not connected, skipping SeekAsync {1}", prefix, seekData)

            | ConsumerMessage.ReachedEndOfTheTopic ->

                Log.Logger.LogWarning("{0} ReachedEndOfTheTopic", prefix)
                hasReachedEndOfTopic <- true
                failWaiters <| TopicTerminatedException("Topic has been terminated")

            | ConsumerMessage.HasMessageAvailable channel ->

                Log.Logger.LogDebug("{0} HasMessageAvailable", prefix)

                // avoid null reference
                let startMessageId = startMessageId |> Option.defaultValue lastDequeuedMessageId

                // we haven't read yet. use startMessageId for comparison
                if lastDequeuedMessageId = MessageId.Earliest then
                    // If the last seek is called with timestamp, startMessageId cannot represent the position to start, so we
                    // have to get the mark-delete position from the GetLastMessageId response to compare as well.
                    // if we are starting from latest, we should seek to the actual last message first.
                    // allow the last one to be read when read head inclusively.
                    if startMessageId = MessageId.Latest || hasSoughtByTimestamp then
                        backgroundTask {
                            try
                                let! lastMessageIdResult = getLastMessageIdAsync()
                                let lastMessageId = lastMessageIdResult.LastMessageId
                                // if the consumer is configured to read inclusive then we need to seek to the last message
                                if consumerConfig.ResetIncludeHead && not hasSoughtByTimestamp then
                                    do! postAndAsyncReply this.Mb (fun channel ->
                                                    SeekAsync (SeekType.MessageId lastMessageId, channel))
                                match lastMessageIdResult.MarkDeletePosition with
                                | Some markDeletePosition ->
                                    if lastMessageId.EntryId < %0L then
                                        channel.SetResult(false)
                                    else
                                        // we only care about comparing ledger ids and entry ids as mark delete position doesn't have other ids such as batch index
                                        let result =
                                            match markDeletePosition.LedgerId, lastMessageId.LedgerId with
                                            | x, y when x > y -> 1
                                            | x, y when x < y -> -1
                                            | _ ->
                                                match markDeletePosition.EntryId, lastMessageId.EntryId with
                                                | x, y when x > y -> 1
                                                | x, y when x < y -> -1
                                                | _ -> 0

                                        if consumerConfig.ResetIncludeHead then
                                            channel.SetResult(result <= 0)
                                        else
                                            channel.SetResult(result < 0)
                                | None ->
                                    if lastMessageId.EntryId < %0L then
                                        channel.SetResult(false)
                                    else
                                        channel.SetResult(consumerConfig.ResetIncludeHead)
                            with Flatten ex ->
                                channel.SetException ex
                        } |> ignore
                    elif hasMoreMessages this.LastMessageIdInBroker startMessageId consumerConfig.ResetIncludeHead then
                        channel.SetResult(true)
                    else
                        backgroundTask {
                            try
                                let! lastMessageIdResult = getLastMessageIdAsync()
                                this.LastMessageIdInBroker <- lastMessageIdResult.LastMessageId // Concurrent update - handle wisely
                                channel.SetResult(hasMoreMessages this.LastMessageIdInBroker startMessageId consumerConfig.ResetIncludeHead)
                            with Flatten ex ->
                                channel.SetException ex
                        } |> ignore

                else
                    // read before, use lastDequeueMessage for comparison
                    if hasMoreMessages this.LastMessageIdInBroker lastDequeuedMessageId false then
                        channel.SetResult(true)
                    else
                        backgroundTask {
                            try
                                let! lastMessageIdResult = getLastMessageIdAsync()
                                this.LastMessageIdInBroker <- lastMessageIdResult.LastMessageId // Concurrent update - handle wisely
                                channel.SetResult(hasMoreMessages this.LastMessageIdInBroker lastDequeuedMessageId false)
                            with Flatten ex ->
                                channel.SetException ex
                        } |> ignore


            | ConsumerMessage.ActiveConsumerChanged isActive ->

                Log.Logger.LogInformation("{0} ActiveConsumerChanged isActive={1}", prefix, isActive)

            | ConsumerMessage.Tick tick ->

                match tick with
                | StatTick ->
                    stats.TickTime(incomingMessages.Count)
                | ChunkTick ->
                    chunkedMessageTracker.RemoveExpireIncompleteChunkedMessages()

            | ConsumerMessage.GetStats channel ->

                channel.SetResult <| stats.GetStats()

            | ConsumerMessage.ReconsumeLater (msg, ackType, deliverAt, channel) ->

                let acknowledge = trySendAcknowledge ackType EmptyProperties None
                backgroundTask {
                    try
                        do! deadLettersProcessor.ReconsumeLater(msg, deliverAt, acknowledge)
                        channel.SetResult()
                    with Flatten ex ->
                        Log.Logger.LogError(ex, "Send to retry topic exception with topic: {0}, messageId: {1}",
                                        deadLettersProcessor.TopicName, msg.MessageId)
                        untrackMessage msg.MessageId
                        let redeliverSet = RedeliverSet()
                        redeliverSet.Add(msg.MessageId) |> ignore
                        redeliverMessages redeliverSet
                        channel.SetResult()
                } |> ignore

            | ConsumerMessage.ConnectionClosed clientCnx ->

                Log.Logger.LogDebug("{0} ConnectionClosed", prefix)
                failAckRequestsOf clientCnx
                connectionHandler.ConnectionClosed clientCnx

            | ConsumerMessage.ConnectionFailed ex ->

                Log.Logger.LogDebug("{0} ConnectionFailed", prefix)
                let nonRetriableError = ex |> PulsarClientException.isRetriableError |> not
                let timeout = Stopwatch.GetElapsedTime(createConsumerStartTime) > clientConfig.OperationTimeout
                if connectionHandler.ConnectionState = Failed then
                    // Only the connection handler itself fails while the consumer runs: its loop has stopped, and
                    // nothing would connect the consumer again.
                    Log.Logger.LogError(ex, "{0} stopping because its connection handler failed", prefix)
                    subscribeTsc.TrySetException(ex) |> ignore
                    stopConsumer()
                    continueLoop <- false
                elif ((nonRetriableError || timeout) && subscribeTsc.TrySetException(ex)) then
                    Log.Logger.LogInformation("{0} creation failed {1}", prefix,
                                                if nonRetriableError then "with unretriableError" else "after timeout")
                    connectionHandler.Failed(ex)
                    stopConsumer()
                    continueLoop <- false
                elif PulsarClientException.isUnrecoverableError ex then
                    // the topic was deleted after the consumer was created, as when subscribing fails
                    Log.Logger.LogWarning("{0} Closed consumer because topic does not exist anymore. {1}", prefix, ex.Message)
                    connectionHandler.Failed(ex)
                    stopConsumer()
                    continueLoop <- false

            | ClearIncomingMessagesAndGetMessageNumber channel ->

                Log.Logger.LogDebug("{0} ClearIncomingMessagesAndGetMessageNumber", prefix)
                let messageNumber = incomingMessages.Count
                incomingMessages.Clear()
                incomingMessagesSize <- 0L
                unAckedMessageTracker.Clear()
                channel.SetResult messageNumber

            | IncreaseAvailablePermits permits ->

                Log.Logger.LogDebug("{0} IncreaseAvailablePermits {1}", prefix, permits)
                increaseAvailablePermits permits

            | ConsumerMessage.Close channel ->

                Volatile.Write(&closeStarted, true)
                match connectionHandler.ConnectionState with
                | Ready clientCnx ->
                    Volatile.Write(&closingConnection, Some clientCnx)
                    connectionHandler.Closing()
                    Log.Logger.LogInformation("{0} starting close", prefix)
                    let requestId = Generators.getNextRequestId()
                    let payload = Commands.newCloseConsumer consumerId requestId
                    try
                        do! acksGroupingTracker.FlushAsync <| Ready clientCnx
                        let! response = clientCnx.SendAndWaitForReply requestId payload
                        response |> PulsarResponseType.GetEmpty
                        clientCnx.RemoveConsumer(consumerId)
                        connectionHandler.Closed()
                        stopConsumer()
                        channel.SetResult()
                    with Flatten ex ->
                        Log.Logger.LogError(ex, "{0} failed to send close to server, doing local close", prefix)
                        connectionHandler.Closed()
                        stopConsumer()
                        channel.SetResult()
                | _ ->
                    Log.Logger.LogWarning("{0} closing but current state {1}, doing local close", prefix, connectionHandler.ConnectionState)
                    connectionHandler.Closed()
                    stopConsumer()
                    channel.SetResult()
                continueLoop <- false

            | ConsumerMessage.Unsubscribe channel ->

                match connectionHandler.ConnectionState with
                | Ready clientCnx ->
                    // for a close that is finished without the mailbox, while the mailbox still waits here
                    Volatile.Write(&closingConnection, Some clientCnx)
                    connectionHandler.Closing()
                    Log.Logger.LogInformation("{0} starting unsubscribe ", prefix)
                    let requestId = Generators.getNextRequestId()
                    let payload = Commands.newUnsubscribeConsumer consumerId requestId
                    try
                        do! acksGroupingTracker.FlushAsync <| Ready clientCnx
                        let! response = clientCnx.SendAndWaitForReply requestId payload
                        response |> PulsarResponseType.GetEmpty
                        clientCnx.RemoveConsumer(consumerId)
                        connectionHandler.Closed()
                        stopConsumer()
                        channel.SetResult()
                    with Flatten ex ->
                        Log.Logger.LogError(ex, "{0} failed to unsubscribe", prefix)
                        match connectionHandler.ConnectionState with
                        | Closing ->
                            // As in the Java client, the consumer is ready again: it can go on, and be closed. What
                            // its connection told it meanwhile, such as that it has closed, is next in the mailbox.
                            connectionHandler.SetReady clientCnx
                        | Closed when not stopped ->
                            // closed without its mailbox meanwhile, which leaves the waiters to the mailbox
                            stopConsumer()
                        | _ ->
                            ()
                        channel.SetException ex

                    if connectionHandler.ConnectionState = Closed then
                        continueLoop <- false
                | _ ->
                    Log.Logger.LogError("{0} can't unsubscribe since not connected", prefix)
                    NotConnectedException "Not connected to broker" |> channel.SetException
        } :> Task).ContinueWith(fun t ->
            let mutable recovering = false
            try
                let ex = loopFailure t
                if not (isNull ex) then
                    if subscribeTsc.Task.IsCompletedSuccessfully then
                        recovering <- true
                        backgroundTask {
                            try
                                do! recoverMailboxFailure ex
                                match connectionHandler.ConnectionState with
                                | Uninitialized | Connecting | Ready _ -> startMailboxLoop() |> ignore
                                | _ ->
                                    // The state changed while the consumer was recovering, e.g. it was closed without
                                    // its mailbox, so nothing has stopped the consumer yet and failed its waiters.
                                    if not stopped then
                                        stopConsumer()
                                    drainStoppedMailbox()
                            with recoveryEx ->
                                Log.Logger.LogCritical(recoveryEx, "{0} failed to recover consumer for topic {1}",
                                                       prefix, topicName)
                                try
                                    failRecoveryBacklog recoveryEx
                                    failMailbox recoveryEx
                                finally
                                    drainStoppedMailbox()
                        } |> ignore
                    else
                        // fail the subscription instead of retrying it
                        failMailbox ex
                else
                    Log.Logger.LogInformation("{0} mailbox has stopped normally", prefix)
            finally
                if not recovering then
                    // only after cleanup, so a queued Close can't complete before the consumer has stopped
                    drainStoppedMailbox())

    do startMailboxLoop() |> ignore

    do startStatTimer()
    do startChunkTimer()

    abstract member ReceiveIndividualMessagesFromBatch:
        RawMessage -> struct ((string -> byte [] -> 'T) * ISchema<'T>) -> bool -> unit
    default this.ReceiveIndividualMessagesFromBatch (rawMessage: RawMessage) decoder isMessageUndecryptable =
        let batchSize = rawMessage.Metadata.NumMessages
        let acker = BatchMessageAcker(batchSize)
        batchAckers[struct(rawMessage.MessageId.LedgerId, rawMessage.MessageId.EntryId)] <- acker
        let mutable skippedMessages = 0
        let stream = rawMessage.Payload
        stream.Seek(0L, SeekOrigin.Begin) |> ignore
        use binaryReader = new BinaryReader(stream)
        for i in 0..batchSize-1 do
            if Log.Logger.IsEnabled LogLevel.Debug then
                Log.Logger.LogDebug("{0} processing message num - {1} in batch", prefix, i)
            let singleMessageMetadata = Serializer.DeserializeWithLengthPrefix<SingleMessageMetadata>(stream, PrefixStyle.Fixed32BigEndian)
            let singleMessagePayload = binaryReader.ReadBytes(singleMessageMetadata.PayloadSize)

            if duringSeek.IsSome || (isSameEntry(rawMessage.MessageId) && isPriorBatchIndex(%i)) then
                Log.Logger.LogDebug("{0} Ignoring message from before the startMessageId: {1} in batch", prefix, startMessageId)
                skippedMessages <- skippedMessages + 1
            elif singleMessageMetadata.CompactedOut then
                // message has been compacted out, so don't send to the user
                skippedMessages <- skippedMessages + 1
            elif rawMessage.AckSet.Count > 0 && not rawMessage.AckSet[i] then
                skippedMessages <- skippedMessages + 1
            else
                let messageId = {
                    rawMessage.MessageId with
                        Partition = partitionIndex
                        Type = Batch(%i, acker)
                        TopicName = topicName.CompleteTopicName
                }
                let properties =
                    if singleMessageMetadata.Properties.Count > 0 then
                        singleMessageMetadata.Properties
                        |> Seq.map (fun prop -> (prop.Key, prop.Value))
                        |> readOnlyDict
                    else
                        EmptyProps
                let eventTime =
                    if singleMessageMetadata.ShouldSerializeEventTime() then
                        Nullable(%(int64 singleMessageMetadata.EventTime))
                    else
                        Nullable()
                let message = createMessage rawMessage decoder isMessageUndecryptable messageId singleMessagePayload
                                  singleMessageMetadata.PartitionKey singleMessageMetadata.PartitionKeyB64Encoded properties
                                  %(int64 singleMessageMetadata.SequenceId) singleMessageMetadata.OrderingKey
                                  eventTime singleMessageMetadata.NullValue
                if (rawMessage.RedeliveryCount >= deadLettersProcessor.MaxRedeliveryCount) then
                    deadLettersProcessor.AddMessage(messageId, message)
                enqueueMessage message

        if skippedMessages > 0 then
            increaseAvailablePermits skippedMessages

    abstract member ConsumerIsReconnectedToBroker: unit -> unit
    default this.ConsumerIsReconnectedToBroker() =
        Log.Logger.LogInformation("{0} subscribed to topic {1}", prefix, topicName)
        avalablePermits <- 0

    member internal this.SendFlowPermits numMessages =
        backgroundTask {
            match connectionHandler.ConnectionState, numMessages with
            | Ready clientCnx, numMessages when numMessages > 0 ->
                Log.Logger.LogDebug("{0} SendFlowPermits {1}", prefix, numMessages)
                let flowCommand = Commands.newFlow consumerId numMessages
                let! success = clientCnx.Send flowCommand
                if not success then
                    Log.Logger.LogWarning("{0} failed SendFlowPermits {1}", prefix, numMessages)
            | state, numMessages ->
                Log.Logger.LogDebug("{0} skipping SendFlowPermits, state {1}, numMessages {2}",
                                      prefix, state, numMessages)
        } |> ignore

    member internal this.Waiters with get() = waiters

    member internal this.Mb with get(): Channel<ConsumerMessage<'T>> = mb

    member this.ConsumerId with get() = consumerId

    member this.HasMessageAvailableAsync() =
        connectionHandler.CheckIfActive() |> throwIfNotNull
        postAndAsyncReply mb (fun channel -> HasMessageAvailable channel)

    member this.LastMessageIdInBroker
        with get() = Volatile.Read(&lastMessageIdInBroker)
        and private set value = Volatile.Write(&lastMessageIdInBroker, value)


    override this.Equals consumer =
        consumerId = (consumer :?> IConsumer<'T>).ConsumerId

    override this.GetHashCode () = int consumerId

    member this.InitInternal() =
        connectionHandler.GrabCnx()
        subscribeTsc.Task

    // only before InitInternal, so that the first subscribe already uses it
    member internal this.SetInitialConsumerEpoch(consumerEpoch: ConsumerEpoch) =
        currentConsumerEpoch <- consumerEpoch

    static member Init(consumerConfig: ConsumerConfiguration<'T>, clientConfig: PulsarClientConfiguration,
                       topicName: TopicName, getConnection: Broker * int -> Task<ClientCnx>, partitionIndex: int,
                       hasParent: bool, startMessageId: MessageId option, startMessageRollbackDuration: TimeSpan, lookup: ILookupService,
                       createTopicIfDoesNotExist: bool, schema: ISchema<'T>, schemaProvider: MultiVersionSchemaInfoProvider option,
                       interceptors: ConsumerInterceptors<'T>, cleanup: ConsumerImpl<'T> -> unit, ?consumerEpoch: ConsumerEpoch) =
        backgroundTask {
            let consumer =
                if consumerConfig.ReceiverQueueSize > 0 then
                    ConsumerImpl(consumerConfig, clientConfig, topicName, getConnection, partitionIndex, hasParent,
                                startMessageId, startMessageRollbackDuration, lookup, createTopicIfDoesNotExist,
                                schema, schemaProvider, interceptors, cleanup)
                else
                    ZeroQueueConsumerImpl(consumerConfig, clientConfig, topicName, getConnection, partitionIndex, hasParent,
                                        startMessageId, lookup, createTopicIfDoesNotExist,
                                        schema, schemaProvider, interceptors, cleanup) :> ConsumerImpl<'T>

            consumerEpoch |> Option.iter (fun epoch -> consumer.SetInitialConsumerEpoch epoch)
            do! consumer.InitInternal()
            return consumer
        }

    static member Init(consumerConfig: ConsumerConfiguration<'T>, clientConfig: PulsarClientConfiguration,
                       topicName: TopicName, connectionPool: ConnectionPool, partitionIndex: int,
                       hasParent: bool, startMessageId: MessageId option, startMessageRollbackDuration: TimeSpan, lookup: ILookupService,
                       createTopicIfDoesNotExist: bool, schema: ISchema<'T>, schemaProvider: MultiVersionSchemaInfoProvider option,
                       interceptors: ConsumerInterceptors<'T>, cleanup: ConsumerImpl<'T> -> unit, ?consumerEpoch: ConsumerEpoch) =
        ConsumerImpl.Init(consumerConfig, clientConfig, topicName, connectionPool.GetConnection, partitionIndex, hasParent,
                          startMessageId, startMessageRollbackDuration, lookup, createTopicIfDoesNotExist, schema,
                          schemaProvider, interceptors, cleanup, ?consumerEpoch = consumerEpoch)

    abstract member ReceiveWrappedAsync: CancellationToken -> Task<ResultOrException<Message<'T>>>
    default this.ReceiveWrappedAsync(cancellationToken: CancellationToken) =
        connectionHandler.CheckIfActive() |> throwIfNotNull
        backgroundTask {
            try
                let! msgResult = postAndAsyncReply mb (fun channel -> Receive { CancellationToken = cancellationToken; MessageChannel = channel })
                return Ok msgResult
            with Flatten ex ->
                stats.IncrementNumReceiveFailed()
                return Error ex
        }
    member internal this.RedeliverUnacknowledged msgIds =
        post mb (RedeliverUnacknowledged msgIds)

    interface IConsumer<'T> with

        member this.ReceiveAsync(cancellationToken: CancellationToken) =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            backgroundTask {
                try
                    return! postAndAsyncReply mb (fun channel -> Receive { CancellationToken = cancellationToken; MessageChannel = channel })
                with Flatten ex ->
                    stats.IncrementNumReceiveFailed()
                    return reraize ex
            }

        member this.ReceiveAsync() =
            _this.ReceiveAsync(CancellationToken.None)

        member this.BatchReceiveAsync(cancellationToken: CancellationToken) =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            backgroundTask {
                try
                    return! postAndAsyncReply mb (fun channel -> BatchReceive { CancellationToken = cancellationToken; MessagesChannel = channel })
                with Flatten ex ->
                    stats.IncrementNumBatchReceiveFailed()
                    return reraize ex
            }

        member this.BatchReceiveAsync() =
            _this.BatchReceiveAsync(CancellationToken.None)

        member this.AcknowledgeAsync (msgId: MessageId) =
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                stats.IncrementNumAcksFailed()
                interceptors.OnAcknowledge(this, msgId, exn)
                raise exn

            // no need to IncrementNumAcksFailed, since ack can't fail
            backgroundTask {
                post mb (Acknowledge(msgId, Individual, None))
            }

        member this.AcknowledgeAsync (msgId: MessageId, txn: Transaction) =
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                stats.IncrementNumAcksFailed()
                interceptors.OnAcknowledge(this, msgId, exn)
                raise exn
            backgroundTask {
                if txn |> isNull |> not then
                    try
                        do! txn.RegisterAckedTopic(topicName.CompleteTopicName, consumerConfig.SubscriptionName)
                    with Flatten ex ->
                        // the acknowledgement is not sent, so no ack receipt or error will report it
                        stats.IncrementNumAcksFailed()
                        interceptors.OnAcknowledge(this, msgId, ex)
                        reraize ex

                let task = postAndAsyncReply mb (fun ch -> Acknowledge(msgId, Individual, Some (txn, ch)))
                if (not task.IsFaulted) && (txn |> isNull |> not) then
                    txn.RegisterAckOp(task)
                return! task
            }

        member this.AcknowledgeAsync (msgs: Messages<'T>) =
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                for msg in msgs do
                    stats.IncrementNumAcksFailed()
                    interceptors.OnAcknowledge(this, msg.MessageId, exn)
                raise exn

            backgroundTask {
                for msg in msgs do
                    post mb (Acknowledge(msg.MessageId, Individual, None))
            }

        member this.AcknowledgeAsync (msgIds: MessageId seq) =
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                for msgId in msgIds do
                    stats.IncrementNumAcksFailed()
                    interceptors.OnAcknowledge(this, msgId, exn)
                raise exn
            backgroundTask {
                for msgId in msgIds do
                    post mb (Acknowledge(msgId, AckType.Individual, None))
            }

        member this.AcknowledgeCumulativeAsync (msgId: MessageId) =
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                stats.IncrementNumAcksFailed()
                interceptors.OnAcknowledgeCumulative(this, msgId, exn)
                raise exn

            // no need to IncrementNumAcksFailed, since ack can't fail
            backgroundTask {
                post mb (Acknowledge(msgId, AckType.Cumulative, None))
            }

        member this.AcknowledgeCumulativeAsync (msgId: MessageId, txn: Transaction) =
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                stats.IncrementNumAcksFailed()
                interceptors.OnAcknowledgeCumulative(this, msgId, exn)
                raise exn
            backgroundTask {
                if txn |> isNull |> not then
                    txn.RegisterCumulativeAckConsumer(consumerId, consumerTxnOperations)
                    try
                        do! txn.RegisterAckedTopic(topicName.CompleteTopicName, consumerConfig.SubscriptionName)
                    with Flatten ex ->
                        // the acknowledgement is not sent, so no ack receipt or error will report it
                        stats.IncrementNumAcksFailed()
                        interceptors.OnAcknowledgeCumulative(this, msgId, ex)
                        reraize ex

                let task = postAndAsyncReply mb (fun ch -> Acknowledge(msgId, Cumulative, Some (txn, ch)))
                if (not task.IsFaulted) && (txn |> isNull |> not) then
                    txn.RegisterAckOp(task)
                return! task
            }

        member this.RedeliverUnacknowledgedMessagesAsync () =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            postAndAsyncReply mb (fun channel -> RedeliverAllUnacknowledged (Some channel))

        member this.SeekAsync (messageId: MessageId) =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            postAndAsyncReply mb (fun channel -> SeekAsync (SeekType.MessageId messageId, channel))

        member this.SeekAsync (timestamp: TimeStamp) =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            postAndAsyncReply mb (fun channel -> SeekAsync (SeekType.Timestamp timestamp, channel))


        member this.SeekAsync (resolver: Func<string, SeekType>) : Task<Unit>  =
            let startFrom = resolver.Invoke %topicName.CompleteTopicName
            postAndAsyncReply mb (fun channel -> SeekAsync (startFrom, channel))

        member this.GetLastMessageIdAsync () =
            backgroundTask {
                let! result = getLastMessageIdAsync()
                return result.LastMessageId
            }

        member this.UnsubscribeAsync() =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            postAndAsyncReply mb ConsumerMessage.Unsubscribe

        member this.HasReachedEndOfTopic() = hasReachedEndOfTopic |> Task.FromResult

        member this.NegativeAcknowledge msgId =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            backgroundTask {
                post mb (NegativeAcknowledge(msgId))
            }

        member this.NegativeAcknowledge (msgs: Messages<'T>)  =
            connectionHandler.CheckIfActive() |> throwIfNotNull
            backgroundTask {
                for msg in msgs do
                    post mb (NegativeAcknowledge(msg.MessageId))
            }

        member this.ConsumerId = consumerId

        member this.Topic = %topicName.CompleteTopicName

        member this.Subscription = %consumerConfig.SubscriptionName

        member this.Name = consumerName

        member this.GetStats() =
            backgroundTask {
                return!
                    match connectionHandler.ConnectionState with
                    | Closed | Closing -> raise <| AlreadyClosedException(prefix + "already closed")
                    | _ -> postAndAsyncReply mb ConsumerMessage.GetStats
            }

        member this.ReconsumeLaterAsync (msg: Message<'T>, deliverAt: TimeStamp) =
            if not consumerConfig.RetryEnable then
                failwith "Retry is disabled"
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                stats.IncrementNumAcksFailed()
                interceptors.OnAcknowledge(this, msg.MessageId, exn)
                raise exn
            postAndAsyncReply mb (fun channel -> ReconsumeLater(msg, Individual, deliverAt, channel))

        member this.ReconsumeLaterCumulativeAsync (msg: Message<'T>, deliverAt: TimeStamp) =
            if not consumerConfig.RetryEnable then
                failwith "Retry is disabled"
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                stats.IncrementNumAcksFailed()
                interceptors.OnAcknowledgeCumulative(this, msg.MessageId, exn)
                raise exn
            postAndAsyncReply mb (fun channel -> ReconsumeLater(msg, AckType.Cumulative, deliverAt, channel))

        member this.ReconsumeLaterAsync (msgs: Messages<'T>, deliverAt: TimeStamp) =
            if not consumerConfig.RetryEnable then
                failwith "Retry is disabled"
            let exn = connectionHandler.CheckIfActive()
            if not (isNull exn) then
                for msg in msgs do
                    stats.IncrementNumAcksFailed()
                    interceptors.OnAcknowledge(this, msg.MessageId, exn)
                raise exn
            backgroundTask {
                let! _ =
                    [|
                        for msg in msgs do
                            postAndAsyncReply mb (fun channel -> ReconsumeLater(msg, Individual, deliverAt, channel))
                    |] |> Task.WhenAll
                return ()
            }


        member this.LastDisconnectedTimestamp() =
            connectionHandler.LastDisconnectedTimestamp |> Task.FromResult

        member this.IsConnected() =
            match connectionHandler.ConnectionState with
            | Ready _ -> trueTask
            | _ -> falseTask

    interface IAsyncDisposable with

        member this.DisposeAsync() =
            match connectionHandler.ConnectionState with
            | Closed ->
                ValueTask()
            | Closing when Volatile.Read(&closeStarted) ->
                ValueTask()
            | _ ->
                // Also while the consumer unsubscribes: the close waits behind the unsubscribe, and closes the consumer
                // if that fails. The Java client takes a consumer that unsubscribes for closed already, so one whose
                // unsubscribe then fails stays open with nothing left to close it.
                backgroundTask {
                    try
                        do! (postAndAsyncReply mb ConsumerMessage.Close).WaitAsync(closeTimeout)
                    with :? System.TimeoutException ->
                        closeWithoutMailbox()
                } |> ValueTask


and internal ZeroQueueConsumerImpl<'T> (consumerConfig: ConsumerConfiguration<'T>, clientConfig: PulsarClientConfiguration,
                           topicName: TopicName, getConnection: Broker * int -> Task<ClientCnx>, partitionIndex: int,
                           hasParent: bool, startMessageId: MessageId option,
                           lookup: ILookupService,
                           createTopicIfDoesNotExist: bool, schema: ISchema<'T>,
                           schemaProvider: MultiVersionSchemaInfoProvider option,
                           interceptors: ConsumerInterceptors<'T>, cleanup: ConsumerImpl<'T> -> unit) as this =

    inherit ConsumerImpl<'T>(consumerConfig, clientConfig, topicName, getConnection, partitionIndex, hasParent,
                             startMessageId, TimeSpan.Zero, lookup, createTopicIfDoesNotExist,
                             schema, schemaProvider, interceptors, cleanup)

    let _this = this :> IConsumer<'T>

    let prefix = $"consumer({this.ConsumerId}, {_this.Name}, {partitionIndex})"

    override this.ConsumerIsReconnectedToBroker() =
        base.ConsumerIsReconnectedToBroker()
        if this.Waiters.Count > 0 then
            this.SendFlowPermits this.Waiters.Count

    override this.ReceiveIndividualMessagesFromBatch (_: RawMessage) _ _ =
        Log.Logger.LogError("{0} Closing consumer due to unsupported received batch-message with zero receiver queue size", prefix)
        let _ = postAndAsyncReply this.Mb ConsumerMessage.Close
        let exn =
            $"Unsupported Batch message with 0 size receiver queue for [{consumerConfig.SubscriptionName}]-[{consumerConfig.ConsumerName}]"
            |> InvalidMessageException
        raise exn

    override this.ReceiveWrappedAsync(ct) =
        this.SendFlowPermits 1
        base.ReceiveWrappedAsync(ct)

    interface IConsumer<'T> with
        override this.ReceiveAsync(cancellationToken: CancellationToken) =
            backgroundTask {
                match! this.ReceiveWrappedAsync(cancellationToken) with
                | Ok msg ->
                    return msg
                | Error exn ->
                    return reraize exn
            }

        override this.ReceiveAsync() =
            _this.ReceiveAsync(CancellationToken.None)

        override this.BatchReceiveAsync() =
            backgroundTask {
                return raise (NotSupportedException "BatchReceiveAsync not supported.")
            }