module Pulsar.Client.UnitTests.Internal.ConsumerImplTests

open System
open System.IO
open System.IO.Pipelines
open System.Runtime.ExceptionServices
open System.Threading.Tasks
open Expecto
open FSharp.UMX
open pulsar.proto
open Pulsar.Client.Api
open Pulsar.Client.Common
open Pulsar.Client.Internal
open Pulsar.Client.Transaction
open Pulsar.Client.UnitTests.Internal.ConnectionHandlerTests
open Pulsar.Client.UnitTests.Internal.LocalBroker
open Pulsar.Client.UnitTests.Internal.ProducerImplTests

let private clientConfig =
    { PulsarClientConfiguration.Default with
        StatsInterval = TimeSpan.FromMinutes(1.0)
        KeepAliveInterval = TimeSpan.FromMinutes(1.0) }

let private consumerConfig =
    { ConsumerConfiguration<byte[]>.Default with
        Topics = [| TopicName("public/default/consumer-creation") |]
        SubscriptionName = %"test-subscription" }

let private replyError (broker: BrokerConnection) (command: BaseCommand) error =
    broker.Reply(
        BaseCommand(
            ``type`` = BaseCommand.Type.Error,
            Error = CommandError(RequestId = command.Subscribe.RequestId, Error = error, Message = string error)))

let private closeConsumer (broker: BrokerConnection) (consumer: ConsumerImpl<byte[]>) =
    task {
        let closing = (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask()
        // the consumer asks for messages first
        let mutable close: BaseCommand = null
        while isNull close do
            let! (command: BaseCommand) = broker.ReadCommand()
            if command.``type`` = BaseCommand.Type.CloseConsumer then
                close <- command
        do! broker.Reply(
            BaseCommand(
                ``type`` = BaseCommand.Type.Success,
                Success = CommandSuccess(RequestId = close.CloseConsumer.RequestId)))
        do! closing.WaitAsync(testTimeout)
    }

// the consumer sends other commands in between, such as the one that asks for messages
let private readCommandOf (commandType: BaseCommand.Type) (broker: BrokerConnection) =
    task {
        let mutable found: BaseCommand = null
        while isNull found do
            let! (command: BaseCommand) = broker.ReadCommand()
            if command.``type`` = commandType then
                found <- command
        return found
    }

let private readClose (broker: BrokerConnection) =
    readCommandOf BaseCommand.Type.CloseConsumer broker

let private succeed (broker: BrokerConnection) requestId =
    broker.Reply(BaseCommand(``type`` = BaseCommand.Type.Success, Success = CommandSuccess(RequestId = requestId)))

let private refuse (broker: BrokerConnection) requestId =
    broker.Reply(
        BaseCommand(
            ``type`` = BaseCommand.Type.Error,
            Error = CommandError(RequestId = requestId, Error = ServerError.PersistenceError, Message = "Refused")))

/// A consumer that has subscribed.
let private startConsumer (broker: BrokerConnection) config (consumerClientConfig: PulsarClientConfiguration) =
    task {
        let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(config, consumerClientConfig)
        let! (subscribe: BaseCommand) = broker.ReadCommand()
        Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
        do! succeed broker subscribe.Subscribe.RequestId
        return! starting.WaitAsync(testTimeout)
    }

// its metadata is missing, which the consumer's mailbox doesn't expect
let private malformedMessage () =
    { MessageId = {
        LedgerId = %1L
        EntryId = %1L
        Type = Single
        Partition = -1
        TopicName = %""
        ChunkMessageIds = None
      }
      ConsumerEpoch = Nullable()
      Metadata = Unchecked.defaultof<Metadata>
      Payload = new MemoryStream [||]
      RedeliveryCount = 0
      MessageKey = ""
      IsKeyBase64Encoded = false
      CheckSumValid = true
      Properties = null
      AckSet = null }

[<Tests>]
let tests =
    testList "ConsumerImpl" [
        testTask "Consumer creation retries an error it can retry" {
            use broker = new BrokerConnection(clientConfig)
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig)
            let! (first: BaseCommand) = broker.ReadCommand()
            Expect.equal first.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! replyError broker first ServerError.ServiceNotReady

            // as in the Java client, it subscribes again instead of failing
            let! (second: BaseCommand) = broker.ReadCommand()
            Expect.equal second.``type`` BaseCommand.Type.Subscribe "Expected the consumer to subscribe again"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = second.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)
            do! closeConsumer broker consumer
        }

        testTask "Consumer creation fails at once on an error it can't retry" {
            use broker = new BrokerConnection(clientConfig)
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig)
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! replyError broker command ServerError.AuthorizationError
            let! _ = expectFailure<AuthorizationException> starting
            return ()
        }

        testTask "A consumer gives the subscription it was created with" {
            use broker = new BrokerConnection(clientConfig)
            let! (consumer: ConsumerImpl<byte[]>) = startConsumer broker consumerConfig clientConfig
            // as in the Java client's getSubscription
            Expect.equal (consumer :> IConsumer<byte[]>).Subscription "test-subscription" "Expected the configured subscription"
            do! closeConsumer broker consumer
        }

        testTask "Consumer fails retained requests queued behind close after recovery" {
            use broker = new BrokerConnection(clientConfig)
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig)
            let! (firstSubscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal firstSubscribe.``type`` BaseCommand.Type.Subscribe "Expected initial subscription"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = firstSubscribe.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)
            let receive: Task<Message<byte[]>> = (consumer :> IConsumer<byte[]>).ReceiveAsync()

            let rawMessage =
                { MessageId = {
                    LedgerId = %1L
                    EntryId = %1L
                    Type = Single
                    Partition = -1
                    TopicName = %""
                    ChunkMessageIds = None
                  }
                  ConsumerEpoch = Nullable()
                  Metadata = Unchecked.defaultof<Metadata>
                  Payload = new MemoryStream [||]
                  RedeliveryCount = 0
                  MessageKey = ""
                  IsKeyBase64Encoded = false
                  CheckSumValid = true
                  Properties = null
                  AckSet = null }
            Expect.isTrue (consumer.Mb.Writer.TryWrite(ConsumerMessage.MessageReceived(struct(rawMessage, broker.Connection))))
                "The malformed message should reach the consumer mailbox"

            let mutable close: BaseCommand = null
            while isNull close do
                let! (command: BaseCommand) = broker.ReadCommand()
                if command.``type`` = BaseCommand.Type.CloseConsumer then
                    close <- command
            Expect.equal close.``type`` BaseCommand.Type.CloseConsumer "Unexpected mailbox failures should close the old broker consumer"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = close.CloseConsumer.RequestId)))

            let! (reSubscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal reSubscribe.``type`` BaseCommand.Type.Subscribe "The consumer should resubscribe after recovery"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = reSubscribe.Subscribe.RequestId)))

            let metadata =
                { NumMessages = 1
                  NumChunks = 0
                  TotalChunkMsgSize = 0
                  HasNumMessagesInBatch = false
                  CompressionType = CompressionType.None
                  UncompressedMessageSize = 1
                  SchemaVersion = None
                  SequenceId = %0L
                  ChunkId = %0
                  PublishTime = %DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                  Uuid = %""
                  EncryptionKeys = [||]
                  EncryptionParam = [||]
                  EncryptionAlgo = ""
                  EventTime = Nullable()
                  OrderingKey = [||]
                  ReplicatedFrom = ""
                  ProducerName = ""
                  NullValue = false }
            let deliveredMessage =
                { rawMessage with
                    MessageId = { rawMessage.MessageId with EntryId = %2L }
                    Metadata = metadata
                    Payload = new MemoryStream [| 42uy |] }
            Expect.isTrue (consumer.Mb.Writer.TryWrite(ConsumerMessage.MessageReceived(struct(deliveredMessage, broker.Connection))))
                "The next message should reach the recovered consumer"
            let! (message: Message<byte[]>) = receive.WaitAsync(testTimeout)
            Expect.equal message.Data [| 42uy |] "The pending receive should complete after recovery"

            let malformedMessage = { rawMessage with Payload = new MemoryStream [||] }
            Expect.isTrue (consumer.Mb.Writer.TryWrite(ConsumerMessage.MessageReceived(struct(malformedMessage, broker.Connection))))
                "A second malformed message should trigger recovery"

            let mutable recoveryClose: BaseCommand = null
            while isNull recoveryClose do
                let! (command: BaseCommand) = broker.ReadCommand()
                if command.``type`` = BaseCommand.Type.CloseConsumer then
                    recoveryClose <- command

            let closeChannel = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
            let statsChannel = TaskCompletionSource<ConsumerStats>(TaskCreationOptions.RunContinuationsAsynchronously)
            Expect.isTrue (consumer.Mb.Writer.TryWrite(ConsumerMessage.Close closeChannel))
                "The close request should be queued behind the recovery"
            Expect.isTrue (consumer.Mb.Writer.TryWrite(ConsumerMessage.GetStats statsChannel))
                "The stats request should be retained after the queued close"

            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = recoveryClose.CloseConsumer.RequestId)))
            do! closeChannel.Task.WaitAsync(testTimeout)
            let! _ = expectFailure<AlreadyClosedException> statsChannel.Task
            return ()
        }

        testTask "Closing completes although the mailbox doesn't get to it" {
            // the connection keeps its default timeouts, so no request timeout ends the broker's silence
            use broker = new BrokerConnection(clientConfig)
            let consumerClientConfig = { clientConfig with OperationTimeout = TimeSpan.FromMilliseconds(250.0) }
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig, consumerClientConfig)
            let! (subscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = subscribe.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)
            let pendingReceive: Task<Message<byte[]>> = (consumer :> IConsumer<byte[]>).ReceiveAsync()

            // the mailbox waits for the broker's answer to a seek, like a mailbox that waits for something that doesn't end
            let seeking: Task<unit> = (consumer :> IConsumer<byte[]>).SeekAsync(MessageId.Earliest)
            let! (seek: BaseCommand) = readCommandOf BaseCommand.Type.Seek broker
            let closing = (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask()

            // as in the Java client, the close takes no longer than its request can take, and the broker is told
            let! (_: BaseCommand) = readClose broker
            do! closing.WaitAsync(testTimeout)
            Expect.isFalse seeking.IsCompleted "The mailbox still waits for the seek"
            Expect.throwsT<AlreadyClosedException> (fun () -> (consumer :> IConsumer<byte[]>).ReceiveAsync() |> ignore)
                "The consumer is closed"

            // the mailbox finishes the close once it gets to it
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = seek.Seek.RequestId)))
            let! _ = expectFailure<AlreadyClosedException> pendingReceive
            let! _ = expectFailure<AlreadyClosedException> seeking
            return ()
        }

        testTask "A consumer closed while it recovers fails its pending receives" {
            // the connection keeps its default timeouts, so no request timeout ends the broker's silence
            use broker = new BrokerConnection(clientConfig)
            let consumerClientConfig = { clientConfig with OperationTimeout = TimeSpan.FromMilliseconds(250.0) }
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig, consumerClientConfig)
            let! (subscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = subscribe.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)
            let pendingReceive: Task<Message<byte[]>> = (consumer :> IConsumer<byte[]>).ReceiveAsync()

            // the consumer recovers from a message its mailbox can't process, and first closes at the broker
            Expect.isTrue (consumer.Mb.Writer.TryWrite(ConsumerMessage.MessageReceived(struct(malformedMessage (), broker.Connection))))
                "The malformed message should reach the consumer mailbox"
            let! (recoveryClose: BaseCommand) = readClose broker

            // the broker doesn't answer, so the recovery outlasts the close, which then happens without the mailbox
            let closing = (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask()
            let! (_: BaseCommand) = readClose broker
            do! closing.WaitAsync(testTimeout)
            Expect.isFalse pendingReceive.IsCompleted "Only the mailbox can fail the pending receives"

            // the recovery finds the consumer closed: nothing restarts its mailbox, so the receives are failed here
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = recoveryClose.CloseConsumer.RequestId)))
            let! _ = expectFailure<AlreadyClosedException> pendingReceive
            return ()
        }

        testSequenced <| testTask "A consumer fails its receives when its connection handler stops" {
            use broker = new BrokerConnection(clientConfig)
            let! (starting: Task<ConsumerImpl<byte[]>>) =
                broker.CreateConsumer({ consumerConfig with ConsumerName = "handler-failure-consumer" })
            let! (subscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = subscribe.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)
            let pendingReceive: Task<Message<byte[]>> = (consumer :> IConsumer<byte[]>).ReceiveAsync()

            let original = Log.Logger
            try
                // the consumer's connection handler fails wherever it deals with the closed connection
                Log.Logger <-
                    FailingLogger(original, fun message ->
                        message.Contains "handler-failure-consumer" && message.Contains "ConnectionHandler")
                broker.Disconnect()

                // nothing connects the consumer again, so its receives must not wait for messages
                let! _ = expectFailure<AlreadyClosedException> pendingReceive
                Expect.throwsT<NotConnectedException> (fun () -> (consumer :> IConsumer<byte[]>).ReceiveAsync() |> ignore)
                    "Later receives are refused"
            finally
                Log.Logger <- original
        }

        testTask "A consumer whose mailbox stalls in its close is closed at the broker without it" {
            // the connection keeps its default timeouts, so no request timeout ends the broker's silence
            use broker = new BrokerConnection(clientConfig)
            let consumerClientConfig = { clientConfig with OperationTimeout = TimeSpan.FromMilliseconds(250.0) }
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig, consumerClientConfig)
            let! (subscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = subscribe.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)

            // the mailbox begins to close, and waits for the broker
            let closing = (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask()
            let! (mailboxClose: BaseCommand) = readClose broker

            // the close is finished without the mailbox, on the connection the mailbox was closing on
            let! (close: BaseCommand) = readClose broker
            Expect.notEqual close.CloseConsumer.RequestId mailboxClose.CloseConsumer.RequestId "The broker is asked again"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = close.CloseConsumer.RequestId)))
            do! closing.WaitAsync(testTimeout)
        }

        testTask "A consumer closed without its mailbox closes its connection when the broker refuses the close" {
            // the connection keeps its default timeouts, so no request timeout ends the broker's silence
            use broker = new BrokerConnection(clientConfig)
            let consumerClientConfig = { clientConfig with OperationTimeout = TimeSpan.FromMilliseconds(250.0) }
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig, consumerClientConfig)
            let! (subscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = subscribe.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)

            // the mailbox waits for the broker's answer to a seek, and never gets to the close
            let seeking: Task<unit> = (consumer :> IConsumer<byte[]>).SeekAsync(MessageId.Earliest)
            seeking.ContinueWith(fun (seek: Task<unit>) -> seek.Exception |> ignore) |> ignore
            let! (_: BaseCommand) = readCommandOf BaseCommand.Type.Seek broker
            let closing = (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask()
            let! (close: BaseCommand) = readClose broker
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Error,
                    Error = CommandError(
                        RequestId = close.CloseConsumer.RequestId,
                        Error = ServerError.PersistenceError,
                        Message = "Close rejected")))
            do! closing.WaitAsync(testTimeout)

            // The consumer is off its connection, so the broker only lets go of it with the connection. An exclusive
            // subscription would stay taken otherwise.
            let deadline = DateTime.UtcNow + testTimeout
            while broker.Connection.IsActive && DateTime.UtcNow < deadline do
                do! Task.Delay(10)
            Expect.isFalse broker.Connection.IsActive "The connection is closed"
        }

        testTask "A consumer closed without its mailbox closes its connection when the close can't be sent" {
            // the connection keeps its default timeouts, and its keep-alive doesn't run within the test
            use broker = new BrokerConnection(clientConfig)
            let consumerClientConfig = { clientConfig with OperationTimeout = TimeSpan.FromMilliseconds(250.0) }
            let! (starting: Task<ConsumerImpl<byte[]>>) = broker.CreateConsumer(consumerConfig, consumerClientConfig)
            let! (subscribe: BaseCommand) = broker.ReadCommand()
            Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = subscribe.Subscribe.RequestId)))
            let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)

            // The connection waits for a write that doesn't end, as on a socket the broker has stopped reading. It
            // sends nothing that comes after, and a request only gets its timeout when it is sent.
            let write = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
            broker.Connection.SendAndForget(struct ((fun (_: PipeWriter) -> write.Task), BaseCommand.Type.Ping))
            try
                // neither the mailbox's close nor the one made without the mailbox is sent
                do! (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask().WaitAsync(testTimeout)

                // The consumer is off its connection, so the broker only lets go of it with the connection. An
                // exclusive subscription would stay taken otherwise.
                let deadline = DateTime.UtcNow + testTimeout
                while broker.Connection.IsActive && DateTime.UtcNow < deadline do
                    do! Task.Delay(10)
                Expect.isFalse broker.Connection.IsActive "The connection is closed"
            finally
                write.TrySetResult() |> ignore
        }

        // sequenced: it replaces the logger that everything shares
        testSequenced <| testTask "A consumer recovers when a cancellation stops its mailbox" {
            use broker = new BrokerConnection(clientConfig)
            let! (consumer: ConsumerImpl<byte[]>) =
                startConsumer broker { consumerConfig with ConsumerName = "cancelled-mailbox-consumer" } clientConfig
            let original = Log.Logger
            try
                Log.Logger <-
                    cancellingLogger original (fun message ->
                        message.Contains "cancelled-mailbox-consumer" && message.Contains "IncreaseAvailablePermits")
                post consumer.Mb (ConsumerMessage.IncreaseAvailablePermits 1)

                // As after any other failure of its mailbox, the consumer closes at the broker and subscribes again. A
                // mailbox that ends cancelled would pass for one that was stopped, and leave the consumer without it.
                let! (close: BaseCommand) = readClose broker
                do! succeed broker close.CloseConsumer.RequestId
                let! (subscribe: BaseCommand) = readCommandOf BaseCommand.Type.Subscribe broker
                do! succeed broker subscribe.Subscribe.RequestId
            finally
                Log.Logger <- original
            do! closeConsumer broker consumer
        }

        testTask "A consumer is ready again after an unsubscribe that the broker refuses" {
            use broker = new BrokerConnection(clientConfig)
            let! (consumer: ConsumerImpl<byte[]>) = startConsumer broker consumerConfig clientConfig
            let unsubscribing: Task<unit> = (consumer :> IConsumer<byte[]>).UnsubscribeAsync()
            let! (unsubscribe: BaseCommand) = readCommandOf BaseCommand.Type.Unsubscribe broker
            do! refuse broker unsubscribe.Unsubscribe.RequestId
            let! _ = expectFailure<BrokerPersistenceException> unsubscribing

            // As in the Java client. A consumer that stayed as it was while it unsubscribed could not be used, and
            // nothing would close it at the broker either.
            let! (connected: bool) = (consumer :> IConsumer<byte[]>).IsConnected()
            Expect.isTrue connected "The consumer is ready again"
            do! closeConsumer broker consumer
        }

        testTask "A consumer whose connection closes while it unsubscribes connects again" {
            let unsubscribeReceived = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
            // it answers no unsubscribe
            let broker =
                new LocalBroker(fun command _ ->
                    if command.``type`` = BaseCommand.Type.Unsubscribe then
                        unsubscribeReceived.TrySetResult() |> ignore)
            broker.ReleaseCloses()
            let connectionPool = ConnectionPool(clientConfig)
            try
                let! (consumerImpl: ConsumerImpl<byte[]>) =
                    ConsumerImpl.Init(consumerConfig, clientConfig, consumerConfig.SingleTopic, connectionPool, -1,
                                      false, None, TimeSpan.Zero, lookupFor broker, true, Schema.BYTES(), None,
                                      ConsumerInterceptors<byte[]>.Empty, ignore).WaitAsync(testTimeout)
                let consumer = consumerImpl :> IConsumer<byte[]>
                let unsubscribing: Task<unit> = consumer.UnsubscribeAsync()
                do! unsubscribeReceived.Task.WaitAsync(testTimeout)
                broker.DropConnections()
                let! _ = expectFailure<ConnectException> unsubscribing

                // The consumer is ready again, and then gets to what its connection told it meanwhile: it connects
                // like any other consumer that has lost its connection. In the Java client it stays without one.
                let deadline = DateTime.UtcNow + testTimeout
                while broker.Subscriptions < 2 && DateTime.UtcNow < deadline do
                    do! Task.Delay(10)
                Expect.equal broker.Subscriptions 2 "The consumer has subscribed again"
                do! consumer.DisposeAsync().AsTask().WaitAsync(testTimeout)
            finally
                connectionPool.CloseAllConnections().Wait(testTimeout) |> ignore
                (broker :> IDisposable).Dispose()
        }

        testTask "A pending transactional acknowledgement is failed when the connection is lost" {
            // The broker never answers the acknowledgement, as one in flight when the broker goes away.
            let ackReceived = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
            let broker =
                new LocalBroker(fun command _ ->
                    if command.``type`` = BaseCommand.Type.Ack then
                        ackReceived.TrySetResult() |> ignore)
            broker.ReleaseCloses()
            let connectionPool = ConnectionPool(clientConfig)
            try
                let! (consumerImpl: ConsumerImpl<byte[]>) =
                    ConsumerImpl.Init(consumerConfig, clientConfig, consumerConfig.SingleTopic, connectionPool, -1,
                                      false, None, TimeSpan.Zero, lookupFor broker, true, Schema.BYTES(), None,
                                      ConsumerInterceptors<byte[]>.Empty, ignore).WaitAsync(testTimeout)
                let consumer = consumerImpl :> IConsumer<byte[]>
                let txnOperations =
                    { AddPublishPartitionToTxn = fun _ -> Task.FromResult()
                      AddSubscriptionToTxn = fun _ -> Task.FromResult()
                      Commit = fun _ -> Task.FromResult()
                      Abort = fun _ -> Task.FromResult() }
                let txn =
                    Transaction(TimeSpan.FromMinutes(1.0), txnOperations,
                                { LeastSigBits = 1UL; MostSigBits = 2UL })
                let messageId =
                    { LedgerId = %1L
                      EntryId = %1L
                      Type = Single
                      Partition = -1
                      TopicName = %""
                      ChunkMessageIds = None }
                let acking: Task<unit> = consumer.AcknowledgeAsync(messageId, txn)
                // The broker has the acknowledgement, so the consumer waits for its receipt.
                do! ackReceived.Task.WaitAsync(testTimeout)

                // The broker goes away before it answers.
                broker.DropConnections()

                // The receipt can only arrive on the connection that is gone, so the consumer must fail the ack
                // instead of leaving the application and the transaction waiting for it.
                let! _ = expectFailure<ConnectException> acking

                // it counts as a failed acknowledgement, in the interval that the statistics close next
                post consumerImpl.Mb (ConsumerMessage.Tick ConsumerTickType.StatTick)
                let! (stats: ConsumerStats) = consumer.GetStats().WaitAsync(testTimeout)
                Expect.equal stats.NumAcksFailed 1L "The failed acknowledgement is counted"
                do! consumer.DisposeAsync().AsTask().WaitAsync(testTimeout)
            finally
                connectionPool.CloseAllConnections().Wait(testTimeout) |> ignore
                (broker :> IDisposable).Dispose()
        }

        testTask "A pending transactional acknowledgement survives the close of another connection" {
            // the broker never answers the acknowledgement, and the test gets the request it would answer
            let ackReceived = TaskCompletionSource<uint64>(TaskCreationOptions.RunContinuationsAsynchronously)
            let broker =
                new LocalBroker(fun command _ ->
                    if command.``type`` = BaseCommand.Type.Ack then
                        ackReceived.TrySetResult(command.Ack.RequestId) |> ignore)
            broker.ReleaseCloses()
            let connectionPool = ConnectionPool(clientConfig)
            use otherBroker = new BrokerConnection(clientConfig)
            try
                let! (consumerImpl: ConsumerImpl<byte[]>) =
                    ConsumerImpl.Init(consumerConfig, clientConfig, consumerConfig.SingleTopic, connectionPool, -1,
                                      false, None, TimeSpan.Zero, lookupFor broker, true, Schema.BYTES(), None,
                                      ConsumerInterceptors<byte[]>.Empty, ignore).WaitAsync(testTimeout)
                let consumer = consumerImpl :> IConsumer<byte[]>
                let txnOperations =
                    { AddPublishPartitionToTxn = fun _ -> Task.FromResult()
                      AddSubscriptionToTxn = fun _ -> Task.FromResult()
                      Commit = fun _ -> Task.FromResult()
                      Abort = fun _ -> Task.FromResult() }
                let txn =
                    Transaction(TimeSpan.FromMinutes(1.0), txnOperations,
                                { LeastSigBits = 1UL; MostSigBits = 2UL })
                let messageId =
                    { LedgerId = %1L
                      EntryId = %1L
                      Type = Single
                      Partition = -1
                      TopicName = %""
                      ChunkMessageIds = None }
                let acking: Task<unit> = consumer.AcknowledgeAsync(messageId, txn)
                let! (ackRequestId: uint64) = ackReceived.Task.WaitAsync(testTimeout)

                // The close of a connection the acknowledgement was not sent on, as one that arrives late after the
                // consumer has reconnected, doesn't concern it. The mailbox gets the receipt right after that close,
                // and a receipt only completes a request that is still pending: had the close failed it, the
                // acknowledgement would fail here.
                post consumerImpl.Mb (ConsumerMessage.ConnectionClosed otherBroker.Connection)
                post consumerImpl.Mb (ConsumerMessage.AckReceipt %ackRequestId)
                do! acking.WaitAsync(testTimeout)
                do! consumer.DisposeAsync().AsTask().WaitAsync(testTimeout)
            finally
                connectionPool.CloseAllConnections().Wait(testTimeout) |> ignore
                (broker :> IDisposable).Dispose()
        }

        testTask "A second close doesn't wait for the one in flight" {
            use broker = new BrokerConnection(clientConfig)
            let! (consumer: ConsumerImpl<byte[]>) = startConsumer broker consumerConfig clientConfig
            let closing = (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask()
            let! (close: BaseCommand) = readClose broker

            // as in the Java client, where closing a consumer that is being closed completes at once
            let closingAgain = (consumer :> IConsumer<byte[]>).DisposeAsync()
            Expect.isTrue closingAgain.IsCompleted "The second close is complete"
            Expect.isFalse closing.IsCompleted "The first close waits for the broker"
            do! succeed broker close.CloseConsumer.RequestId
            do! closing.WaitAsync(testTimeout)
        }

        testTask "A consumer disposed while it unsubscribes is closed once the unsubscribe has failed" {
            use broker = new BrokerConnection(clientConfig)
            let! (consumer: ConsumerImpl<byte[]>) = startConsumer broker consumerConfig clientConfig
            let unsubscribing: Task<unit> = (consumer :> IConsumer<byte[]>).UnsubscribeAsync()
            let! (unsubscribe: BaseCommand) = readCommandOf BaseCommand.Type.Unsubscribe broker

            // The unsubscribe has no answer yet. A close that took the consumer for closed already would leave it
            // open once the unsubscribe has failed.
            let closing = (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask()
            do! refuse broker unsubscribe.Unsubscribe.RequestId
            let! _ = expectFailure<BrokerPersistenceException> unsubscribing

            let! (close: BaseCommand) = readClose broker
            Expect.isFalse closing.IsCompleted "The close waits for the broker"
            do! succeed broker close.CloseConsumer.RequestId
            do! closing.WaitAsync(testTimeout)
        }

        testTask "A consumer disposed while its unsubscribe can't be sent closes its connection" {
            // the connection keeps its default timeouts, and its keep-alive doesn't run within the test
            use broker = new BrokerConnection(clientConfig)
            let consumerClientConfig = { clientConfig with OperationTimeout = TimeSpan.FromMilliseconds(250.0) }
            let! (consumer: ConsumerImpl<byte[]>) = startConsumer broker consumerConfig consumerClientConfig
            let pendingReceive: Task<Message<byte[]>> = (consumer :> IConsumer<byte[]>).ReceiveAsync()

            // The connection waits for a write that doesn't end, as on a socket the broker has stopped reading. It
            // sends nothing that comes after, and a request only gets its timeout when it is sent.
            let write = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
            broker.Connection.SendAndForget(struct ((fun (_: PipeWriter) -> write.Task), BaseCommand.Type.Ping))
            try
                let unsubscribing: Task<unit> = (consumer :> IConsumer<byte[]>).UnsubscribeAsync()
                unsubscribing.ContinueWith(fun (unsubscribe: Task<unit>) -> unsubscribe.Exception |> ignore) |> ignore
                let unsubscribeBegun = DateTime.UtcNow + testTimeout
                while (consumer :> IConsumer<byte[]>).IsConnected().Result && DateTime.UtcNow < unsubscribeBegun do
                    do! Task.Delay(10)

                // neither the unsubscribe nor the close made without the mailbox is sent
                do! (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask().WaitAsync(testTimeout)

                // The consumer is off its connection, so the broker only lets go of it with the connection. An
                // exclusive subscription would stay taken otherwise.
                let deadline = DateTime.UtcNow + testTimeout
                while broker.Connection.IsActive && DateTime.UtcNow < deadline do
                    do! Task.Delay(10)
                Expect.isFalse broker.Connection.IsActive "The connection is closed"

                // the write ends, the unsubscribe fails, and the mailbox finds the consumer closed without it
                write.TrySetResult() |> ignore
                let! _ = expectFailure<AlreadyClosedException> pendingReceive
                return ()
            finally
                write.TrySetResult() |> ignore
        }
    ]

// records the acknowledgements the consumer tells it about, like the one an interceptor that keeps per-message
// state until the acknowledgement relies on
type private AckRecordingInterceptor() =
    member val AckMessageIds = ResizeArray<MessageId>() with get
    member val AckCumulativeMessageIds = ResizeArray<MessageId>() with get
    member val AckExceptions = ResizeArray<exn>() with get
    member val AckCumulativeExceptions = ResizeArray<exn>() with get

    interface IConsumerInterceptor<byte[]> with
        member this.Dispose() = ()
        member this.BeforeConsume(_, message) = message
        member this.OnAcknowledge(_, messageId, ex) =
            lock this.AckMessageIds (fun () ->
                this.AckMessageIds.Add(messageId)
                if not (isNull ex) then this.AckExceptions.Add(ex))
        member this.OnAcknowledgeCumulative(_, messageId, ex) =
            lock this.AckCumulativeMessageIds (fun () ->
                this.AckCumulativeMessageIds.Add(messageId)
                if not (isNull ex) then this.AckCumulativeExceptions.Add(ex))
        member this.OnNegativeAcksSend(_, _) = ()
        member this.OnAckTimeoutSend(_, _) = ()

type private TxnAckFixture =
    { Broker: BrokerConnection
      Consumer: ConsumerImpl<byte[]>
      Interceptor: AckRecordingInterceptor
      Txn: Transaction
      MsgId: MessageId }

// Closes the consumer in whatever state a test leaves it. Connected, it asks the broker, which answers. Disconnected or
// closed already, it closes without the broker.
let private closeFixtureConsumer (broker: BrokerConnection) (consumer: ConsumerImpl<byte[]>) =
    task {
        let! (connected: bool) = (consumer :> IConsumer<byte[]>).IsConnected()
        if connected then
            do! closeConsumer broker consumer
        else
            do! (consumer :> IConsumer<byte[]>).DisposeAsync().AsTask().WaitAsync(testTimeout)
    }

let private withTxnAckFixtureOn (consumerClientConfig: PulsarClientConfiguration) (body: TxnAckFixture -> Task) =
    task {
        use broker = new BrokerConnection(clientConfig)
        let interceptor = new AckRecordingInterceptor()
        let! (starting: Task<ConsumerImpl<byte[]>>) =
            broker.CreateConsumer(consumerConfig, consumerClientConfig,
                                  ConsumerInterceptors<byte[]>([| interceptor |]))
        let! (subscribe: BaseCommand) = broker.ReadCommand()
        Expect.equal subscribe.``type`` BaseCommand.Type.Subscribe "Expected subscription"
        do! succeed broker subscribe.Subscribe.RequestId
        let! (consumer: ConsumerImpl<byte[]>) = starting.WaitAsync(testTimeout)

        // a transaction whose operations complete at once, as the coordinator's would after it accepted them
        let txnOperations =
            { AddPublishPartitionToTxn = fun _ -> Task.FromResult()
              AddSubscriptionToTxn = fun _ -> Task.FromResult()
              Commit = fun _ -> Task.FromResult()
              Abort = fun _ -> Task.FromResult() }
        let txn = Transaction(TimeSpan.FromMinutes(1.0), txnOperations, { MostSigBits = 1UL; LeastSigBits = 2UL })
        let msgId = { LedgerId = %1L; EntryId = %1L; Type = Single; Partition = -1; TopicName = %""; ChunkMessageIds = None }
        let! (failure: ExceptionDispatchInfo) =
            task {
                try
                    do! body { Broker = broker; Consumer = consumer; Interceptor = interceptor; Txn = txn; MsgId = msgId }
                    return null
                with ex ->
                    return ExceptionDispatchInfo.Capture ex
            }

        // The consumer is closed before the broker's connection is disposed. Left open, its timers would keep
        // running, and it would keep trying to subscribe again on the disposed connection while other tests run.
        if isNull failure then
            do! closeFixtureConsumer broker consumer
        else
            // what failed the test is what gets reported, not a close that fails after it
            try
                do! closeFixtureConsumer broker consumer
            with _ ->
                ()
            failure.Throw()
    } :> Task

let private withTxnAckFixture (body: TxnAckFixture -> Task) = withTxnAckFixtureOn clientConfig body

let private replyToAck (f: TxnAckFixture) (ack: BaseCommand) (error: ServerError option) =
    let response = CommandAckResponse(ConsumerId = %f.Consumer.ConsumerId, RequestId = ack.Ack.RequestId)
    error |> Option.iter (fun e -> response.Error <- e; response.Message <- "ack failed")
    f.Broker.Reply(BaseCommand(``type`` = BaseCommand.Type.AckResponse, ackResponse = response))

[<Tests>]
let txnInterceptorTests =
    testList "ConsumerTxnInterceptor" [
        testTask "A transactional acknowledge tells the consumer interceptor" {
            do! withTxnAckFixture (fun f -> task {
                // the application acknowledges within the transaction before it commits
                let acknowledging: Task<unit> = (f.Consumer :> IConsumer<byte[]>).AcknowledgeAsync(f.MsgId, f.Txn)
                let! (ack: BaseCommand) = readCommandOf BaseCommand.Type.Ack f.Broker
                // the broker accepts it, and the consumer's acknowledgement completes
                do! replyToAck f ack None
                do! acknowledging.WaitAsync(testTimeout)

                // as without a transaction, where sendAcknowledge tells the interceptor
                Expect.equal f.Interceptor.AckMessageIds.Count 1
                    "The transactional acknowledgement should have told the interceptor's OnAcknowledge"
                Expect.equal f.Interceptor.AckMessageIds.[0] f.MsgId
                    "The interceptor should have been told about the acknowledged message"
                Expect.equal f.Interceptor.AckCumulativeMessageIds.Count 0 "No cumulative acknowledgement was made"
                Expect.isEmpty f.Interceptor.AckExceptions "The acknowledgement succeeded"
            })
        }

        testTask "A transactional cumulative acknowledge tells the consumer interceptor" {
            do! withTxnAckFixture (fun f -> task {
                let acknowledging: Task<unit> =
                    (f.Consumer :> IConsumer<byte[]>).AcknowledgeCumulativeAsync(f.MsgId, f.Txn)
                let! (ack: BaseCommand) = readCommandOf BaseCommand.Type.Ack f.Broker
                do! replyToAck f ack None
                do! acknowledging.WaitAsync(testTimeout)

                Expect.equal f.Interceptor.AckCumulativeMessageIds.Count 1
                    "The transactional cumulative acknowledgement should have told the interceptor's OnAcknowledgeCumulative"
                Expect.equal f.Interceptor.AckCumulativeMessageIds.[0] f.MsgId
                    "The interceptor should have been told about the acknowledged message"
                Expect.equal f.Interceptor.AckMessageIds.Count 0 "No individual acknowledgement was made"
            })
        }

        testTask "A failed transactional acknowledge tells the consumer interceptor about the failure" {
            do! withTxnAckFixture (fun f -> task {
                let acknowledging: Task<unit> = (f.Consumer :> IConsumer<byte[]>).AcknowledgeAsync(f.MsgId, f.Txn)
                let! (ack: BaseCommand) = readCommandOf BaseCommand.Type.Ack f.Broker
                // the broker rejects it
                do! replyToAck f ack (Some ServerError.UnknownError)
                let! failure =
                    task {
                        try
                            do! acknowledging.WaitAsync(testTimeout)
                            return null
                        with ex -> return ex
                    }
                Expect.isNotNull failure "The acknowledgement should have failed"

                Expect.equal f.Interceptor.AckMessageIds.Count 1
                    "The failed transactional acknowledgement should have told the interceptor's OnAcknowledge"
                Expect.equal f.Interceptor.AckMessageIds.[0] f.MsgId
                    "The interceptor should have been told about the acknowledged message"
                Expect.equal f.Interceptor.AckExceptions.Count 1 "The interceptor should have been given the failure"
                Expect.isNotNull f.Interceptor.AckExceptions.[0] "The failure should not be null"
            })
        }

        testTask "Closing the consumer tells its interceptor about a pending transactional acknowledge" {
            do! withTxnAckFixture (fun f -> task {
                let acknowledging: Task<unit> = (f.Consumer :> IConsumer<byte[]>).AcknowledgeAsync(f.MsgId, f.Txn)
                // the broker never answers the acknowledgement
                let! (_: BaseCommand) = readCommandOf BaseCommand.Type.Ack f.Broker
                Expect.isEmpty f.Interceptor.AckMessageIds "The acknowledgement is still pending"

                do! closeConsumer f.Broker f.Consumer
                let! _ = expectFailure<MessageAcknowledgeException> acknowledging

                Expect.equal f.Interceptor.AckMessageIds.Count 1
                    "The pending transactional acknowledgement should have told the interceptor's OnAcknowledge"
                Expect.equal f.Interceptor.AckMessageIds.[0] f.MsgId
                    "The interceptor should have been told about the acknowledged message"
                Expect.equal f.Interceptor.AckExceptions.Count 1 "The interceptor should have been given the failure"
                Expect.isTrue (f.Interceptor.AckExceptions.[0] :? MessageAcknowledgeException)
                    "The failure should be the one that fails the acknowledgement"
            })
        }

        testTask "A lost connection tells the consumer interceptor about a pending transactional acknowledge" {
            // the consumer stays disconnected: the reconnection waits much longer than the test
            let consumerClientConfig =
                { clientConfig with
                    InitialBackoffInterval = TimeSpan.FromMinutes(5.0)
                    MaxBackoffInterval = TimeSpan.FromMinutes(5.0) }
            do! withTxnAckFixtureOn consumerClientConfig (fun f -> task {
                let acknowledging: Task<unit> = (f.Consumer :> IConsumer<byte[]>).AcknowledgeAsync(f.MsgId, f.Txn)
                // the broker never answers the acknowledgement
                let! (_: BaseCommand) = readCommandOf BaseCommand.Type.Ack f.Broker
                Expect.isEmpty f.Interceptor.AckMessageIds "The acknowledgement is still pending"

                // its receipt can only arrive on the connection that is gone
                f.Broker.Disconnect()
                let! _ = expectFailure<ConnectException> acknowledging

                Expect.equal f.Interceptor.AckMessageIds.Count 1
                    "The pending transactional acknowledgement should have told the interceptor's OnAcknowledge"
                Expect.equal f.Interceptor.AckMessageIds.[0] f.MsgId
                    "The interceptor should have been told about the acknowledged message"
                Expect.equal f.Interceptor.AckExceptions.Count 1 "The interceptor should have been given the failure"
                Expect.isTrue (f.Interceptor.AckExceptions.[0] :? ConnectException)
                    "The failure should be the one that fails the acknowledgement"

                // The failed request is no longer pending, so closing the consumer finds nothing to fail again.
                do! (f.Consumer :> IConsumer<byte[]>).DisposeAsync().AsTask().WaitAsync(testTimeout)
                Expect.equal f.Interceptor.AckMessageIds.Count 1 "The interceptor should have been told only once"
            })
        }

        testTask "A transactional acknowledge of a consumer that isn't connected tells its interceptor" {
            // the consumer stays disconnected: the reconnection waits much longer than the test
            let consumerClientConfig =
                { clientConfig with
                    InitialBackoffInterval = TimeSpan.FromMinutes(5.0)
                    MaxBackoffInterval = TimeSpan.FromMinutes(5.0) }
            do! withTxnAckFixtureOn consumerClientConfig (fun f -> task {
                f.Broker.Disconnect()
                let deadline = DateTime.UtcNow + testTimeout
                while (f.Consumer :> IConsumer<byte[]>).IsConnected().Result && DateTime.UtcNow < deadline do
                    do! Task.Delay(10)
                Expect.isFalse ((f.Consumer :> IConsumer<byte[]>).IsConnected().Result)
                    "The consumer should have noticed that its connection is closed"

                let acknowledging: Task<unit> = (f.Consumer :> IConsumer<byte[]>).AcknowledgeAsync(f.MsgId, f.Txn)
                let! _ = expectFailure<NotConnectedException> acknowledging

                Expect.equal f.Interceptor.AckMessageIds.Count 1
                    "The transactional acknowledgement should have told the interceptor's OnAcknowledge"
                Expect.equal f.Interceptor.AckMessageIds.[0] f.MsgId
                    "The interceptor should have been told about the acknowledged message"
                Expect.equal f.Interceptor.AckExceptions.Count 1 "The interceptor should have been given the failure"
                Expect.isTrue (f.Interceptor.AckExceptions.[0] :? NotConnectedException)
                    "The failure should be the one that fails the acknowledgement"
            })
        }

        testTask "A transactional acknowledge that can't be registered with its transaction tells the consumer interceptor" {
            do! withTxnAckFixture (fun f -> task {
                // an aborted transaction takes no more acknowledgements
                do! f.Txn.Abort()

                let acknowledging: Task<unit> = (f.Consumer :> IConsumer<byte[]>).AcknowledgeAsync(f.MsgId, f.Txn)
                let! _ = expectFailure<InvalidTxnStatusException> acknowledging
                let cumulativeAcknowledging: Task<unit> =
                    (f.Consumer :> IConsumer<byte[]>).AcknowledgeCumulativeAsync(f.MsgId, f.Txn)
                let! _ = expectFailure<InvalidTxnStatusException> cumulativeAcknowledging

                Expect.equal f.Interceptor.AckMessageIds.Count 1
                    "The failed acknowledgement should have told the interceptor's OnAcknowledge"
                Expect.equal f.Interceptor.AckCumulativeMessageIds.Count 1
                    "The failed cumulative acknowledgement should have told the interceptor's OnAcknowledgeCumulative"
                Expect.equal f.Interceptor.AckExceptions.Count 1 "The interceptor should have been given the failure"
                Expect.isTrue (f.Interceptor.AckExceptions.[0] :? InvalidTxnStatusException)
                    "The failure should be the one that fails the acknowledgement"
                Expect.equal f.Interceptor.AckCumulativeExceptions.Count 1
                    "The interceptor should have been given the cumulative failure"
                Expect.isTrue (f.Interceptor.AckCumulativeExceptions.[0] :? InvalidTxnStatusException)
                    "The failure should be the one that fails the cumulative acknowledgement"
            })
        }
    ]
