module Pulsar.Client.UnitTests.Internal.ProducerImplTests

open System
open System.IO
open System.IO.Pipelines
open System.Net
open System.Reflection
open System.Threading
open System.Threading.Tasks
open System.Timers
open Expecto
open FSharp.UMX
open ProtoBuf
open pulsar.proto
open Pulsar.Client.Api
open Pulsar.Client.Common
open Pulsar.Client.Internal
open Pulsar.Client.UnitTests.Internal.ConnectionHandlerTests

let internal testTimeout = TimeSpan.FromSeconds(10.0)

// The stopped-mailbox drain consumes ticks, so mailbox size cannot prove that timers stopped.
let private getTimers (instance: obj) =
    instance.GetType().GetFields(BindingFlags.Instance ||| BindingFlags.NonPublic)
    |> Array.choose (fun field ->
        match field.GetValue(instance) with
        | :? Timer as timer -> Some timer
        | _ -> None)

let internal expectFailure<'T when 'T :> exn> (operation: Task) =
    task {
        try
            do! operation.WaitAsync(testTimeout)
            return failtest "Expected the operation to fail"
        with Flatten ex ->
            Expect.isTrue operation.IsFaulted "The operation must fail rather than reach the test timeout"
            match ex with
            | :? 'T as expected -> return expected
            | _ -> return failtestf "Expected %s, got %O" typeof<'T>.Name ex
    }

type internal BrokerConnection(clientConfig: PulsarClientConfiguration) =
    let incoming = Pipe()
    let outgoing = Pipe()
    let output = outgoing.Reader.AsStream()
    let mutable disconnected = 0
    let producerTimers = ResizeArray<Timer>()
    let connected = TaskCompletionSource<ClientCnx>(TaskCreationOptions.RunContinuationsAsynchronously)
    let endpoint = DnsEndPoint("localhost", 6650)
    let broker = { LogicalAddress = LogicalAddress endpoint; PhysicalAddress = PhysicalAddress endpoint }
    let disconnect() =
        if Interlocked.Exchange(&disconnected, 1) = 0 then
            incoming.Writer.Complete()
    let connection =
        ClientCnx(clientConfig, broker,
            { Input = incoming.Reader; Output = outgoing.Writer; Dispose = disconnect },
            Commands.DEFAULT_MAX_MESSAGE_SIZE, connected, ignore)
    let lookup =
        { new ILookupService with
            member _.GetBroker _ = Task.FromResult broker
            member _.GetPartitionsForTopic _ = failwith "Unexpected partition lookup"
            member _.GetPartitionedTopicMetadata _ = failwith "Unexpected metadata lookup"
            member _.GetTopicsUnderNamespace(_, _) = failwith "Unexpected namespace lookup"
            member _.GetSchema(_, ?schema) = failwith "Unexpected schema lookup"
            member _.UpdateServiceInfo _ = failwith "Unexpected service update"
            member _.Dispose() = () }

    member _.Connection = connection
    member _.Disconnect() = disconnect()

    member _.ReadCommand() =
        task {
            use cancellation = new CancellationTokenSource(testTimeout)
            let sizeBytes = Array.zeroCreate<byte> 4
            do! output.ReadExactlyAsync(sizeBytes.AsMemory(), cancellation.Token)
            let size = BitConverter.ToInt32(sizeBytes) |> int32FromBigEndian
            let frame = Array.zeroCreate<byte> size
            do! output.ReadExactlyAsync(frame.AsMemory(), cancellation.Token)
            let commandSize = BitConverter.ToInt32(frame, 0) |> int32FromBigEndian
            use commandStream = new MemoryStream(frame, 4, commandSize)
            return Serializer.Deserialize<BaseCommand>(commandStream)
        }

    member _.Reply(command: BaseCommand) =
        task {
            use frame = new MemoryStream()
            use writer = new BinaryWriter(frame)
            writer.Write(0)
            Serializer.SerializeWithLengthPrefix(frame, command, PrefixStyle.Fixed32BigEndian)
            let size = int frame.Length - 4
            frame.Position <- 0L
            writer.Write(int32ToBigEndian size)
            let! _ = incoming.Writer.WriteAsync(ReadOnlyMemory(frame.ToArray())).AsTask().WaitAsync(testTimeout)
            return ()
        }

    member this.Connect() =
        task {
            let! sent = connection.Send(connection.NewConnectCommand()).WaitAsync(testTimeout)
            Expect.isTrue sent "The connection handshake should be sent"
            let! connect = this.ReadCommand()
            Expect.equal connect.``type`` BaseCommand.Type.Connect "Expected connection handshake"
            do! this.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Connected,
                    Connected = CommandConnected(
                        ServerVersion = "test-broker",
                        ProtocolVersion = int ProtocolVersion.V19,
                        MaxMessageSize = Commands.DEFAULT_MAX_MESSAGE_SIZE)))
            let! _ = connected.Task.WaitAsync(testTimeout)
            return ()
        }

    // only starts creating the producer, so the test answers its registration
    member this.CreateProducer(config: ProducerConfiguration, interceptors: ProducerInterceptors<byte[]>,
                               cleanup: ProducerImpl<byte[]> -> unit) : Task<Task<ProducerImpl<byte[]>>> =
        task {
            do! this.Connect()
            return ProducerImpl.Init(config, clientConfig, (fun _ -> Task.FromResult connection),
                                     -1, lookup, Schema.BYTES(), interceptors, cleanup)
        }

    // only starts creating the consumer, so the test answers its subscription; the consumer can be given timeouts
    // that differ from those of the connection, and its own interceptors
    member this.CreateConsumer(config: ConsumerConfiguration<byte[]>, ?consumerClientConfig: PulsarClientConfiguration,
                               ?interceptors: ConsumerInterceptors<byte[]>)
                               : Task<Task<ConsumerImpl<byte[]>>> =
        task {
            do! this.Connect()
            return ConsumerImpl.Init(config, defaultArg consumerClientConfig clientConfig, config.SingleTopic,
                                     (fun _ -> Task.FromResult connection),
                                     -1, false, None, TimeSpan.Zero, lookup, true, Schema.BYTES(), None,
                                     defaultArg interceptors (ConsumerInterceptors<byte[]>.Empty), ignore)
        }

    member this.StartProducer(config, interceptors, cleanup) =
        task {
            let! starting = this.CreateProducer(config, interceptors, cleanup)
            let! command = this.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.Producer "Expected producer registration"
            do! this.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.ProducerSuccess,
                    ProducerSuccess = CommandProducerSuccess(
                        RequestId = command.Producer.RequestId,
                        ProducerName = "test-producer",
                        LastSequenceId = -1L)))
            let! producer = starting.WaitAsync(testTimeout)
            producerTimers.AddRange(getTimers producer)
            return producer
        }

    member this.RejectClose() =
        task {
            let! command = this.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.CloseProducer "Expected close request"
            do! this.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Error,
                    Error = CommandError(
                        RequestId = command.CloseProducer.RequestId,
                        Error = ServerError.PersistenceError,
                        Message = "Close rejected")))
        }

    interface IAsyncDisposable with
        member _.DisposeAsync() =
            for timer in producerTimers do
                timer.Dispose()
            connection.Dispose()
            for timer in getTimers connection do
                timer.Dispose()
            output.Dispose()
            incoming.Reader.Complete()
            outgoing.Writer.Complete()
            lookup.Dispose()
            ValueTask()

type private RecordingInterceptor() =
    let events = ResizeArray<string>()
    let disposed = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    member _.Events = lock events (fun () -> List.ofSeq events)
    member _.Disposed = disposed.Task
    interface IProducerInterceptor<byte[]> with
        member _.Eligible _ = true
        member _.BeforeSend(_, message) = message
        member _.OnSendAcknowledgement(_, _, _, exn) =
            if not (isNull exn) then
                lock events (fun () -> events.Add "failed")
        member _.Dispose() =
            lock events (fun () -> events.Add "disposed")
            disposed.TrySetResult() |> ignore

let private clientConfig =
    { PulsarClientConfiguration.Default with
        StatsInterval = TimeSpan.FromMinutes(1.0)
        KeepAliveInterval = TimeSpan.FromMinutes(1.0) }

let private producerConfig =
    { ProducerConfiguration.Default with
        Topic = TopicName("public/default/producer-close") }

let private enqueueMessage (producer: ProducerImpl<byte[]>) payload =
    let message = (producer :> IProducer<byte[]>).NewMessage(payload)
    postAndAsyncReply producer.Mb (fun reply -> BeginSendMessage(struct(message, reply, false)))

let private expectTimersStopped producer =
    let timers = getTimers producer
    Expect.equal timers.Length 4 "Expected all four producer timers"
    for timer in timers do
        Expect.isFalse timer.Enabled "Producer timers must stop before disposal completes"

// answering a request that is already complete throws, which faults the mailbox outside any send
let private crashMailbox (producer: ProducerImpl<byte[]>) =
    let completed = TaskCompletionSource<ProducerStats>()
    completed.SetResult(Unchecked.defaultof<ProducerStats>)
    post producer.Mb (ProducerMessage.GetStats completed)

let private replyReceipt (broker: BrokerConnection) (send: BaseCommand) =
    broker.Reply(
        BaseCommand(
            ``type`` = BaseCommand.Type.SendReceipt,
            SendReceipt = CommandSendReceipt(
                ProducerId = send.Send.ProducerId,
                SequenceId = send.Send.SequenceId,
                HighestSequenceId = send.Send.HighestSequenceId,
                MessageId = MessageIdData(ledgerId = 1UL, entryId = 1UL))))

[<Tests>]
let tests =
    testList "ProducerImpl" [
        testTask "An unexpected send error fails only that message" {
            use broker = new BrokerConnection(clientConfig)
            let config = { producerConfig with BatchingEnabled = false; SendTimeout = TimeSpan.Zero }
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
            let failing =
                postAndAsyncReply producer.Mb (fun reply ->
                    BeginSendMessage(struct(Unchecked.defaultof<MessageBuilder<byte[]>>, reply, false)))
            let! _ = expectFailure<NullReferenceException> failing

            // as in the Java client, the producer stays registered and keeps sending
            let sending = enqueueMessage producer [| 1uy |]
            let! (send: BaseCommand) = broker.ReadCommand()
            Expect.equal send.``type`` BaseCommand.Type.Send "The next message should be sent rather than the producer closed"
            do! replyReceipt broker send
            let! _ = sending.WaitAsync(testTimeout)
            Expect.isTrue broker.Connection.IsActive "A failed send must preserve the shared connection"
        }

        testTask "A batch that can't be built fails only its messages" {
            use broker = new BrokerConnection(clientConfig)
            let config =
                { producerConfig with
                    BatchingEnabled = true
                    BatchingMaxPublishDelay = TimeSpan.FromMinutes(1.0)
                    SendTimeout = TimeSpan.Zero }
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
            // the batch reads the properties only when it is built
            let invalid = (producer :> IProducer<byte[]>).NewMessage([| 1uy |]).WithProperties(null)
            let failing = postAndAsyncReply producer.Mb (fun reply -> BeginSendMessage(struct(invalid, reply, false)))
            do! (postAndAsyncReply producer.Mb ProducerMessage.Flush).WaitAsync(testTimeout)
            let! _ = expectFailure<NullReferenceException> failing

            let sending = enqueueMessage producer [| 2uy |]
            let flushing = postAndAsyncReply producer.Mb ProducerMessage.Flush
            let! (send: BaseCommand) = broker.ReadCommand()
            Expect.equal send.``type`` BaseCommand.Type.Send "The next batch should be sent rather than the producer closed"
            do! replyReceipt broker send
            let! _ = sending.WaitAsync(testTimeout)
            do! flushing.WaitAsync(testTimeout)
        }

        testTask "Producer recovers after an unexpected mailbox exception without writing disposed payloads" {
            use broker = new BrokerConnection(clientConfig)
            let config = { producerConfig with BatchingEnabled = false; SendTimeout = TimeSpan.Zero }
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
            let writing = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
            let release = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
            let write _ =
                writing.TrySetResult() |> ignore
                release.Task :> Task
            let blockedWrite = broker.Connection.Send(struct(write, BaseCommand.Type.Ping))
            do! writing.Task.WaitAsync(testTimeout)
            let sending = enqueueMessage producer [| 1uy |]

            try
                crashMailbox producer
            finally
                release.TrySetResult() |> ignore

            let! sent = blockedWrite.WaitAsync(testTimeout)
            Expect.isTrue sent "The shared writer should resume normally"
            let! (originalSend: BaseCommand) = broker.ReadCommand()
            Expect.equal originalSend.``type`` BaseCommand.Type.Send "The queued send should remain intact"
            let! (close: BaseCommand) = broker.ReadCommand()
            Expect.equal close.``type`` BaseCommand.Type.CloseProducer "Close the producer before re-registering"
            Expect.isFalse sending.IsCompleted "The pending send should survive the mailbox failure"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = close.CloseProducer.RequestId)))

            // as in the Java client, a created producer outlives an unexpected error
            let! (register: BaseCommand) = broker.ReadCommand()
            Expect.equal register.``type`` BaseCommand.Type.Producer "The producer should register again"
            Expect.equal register.Producer.ProducerId close.CloseProducer.ProducerId "The producer should keep its id"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.ProducerSuccess,
                    ProducerSuccess = CommandProducerSuccess(
                        RequestId = register.Producer.RequestId,
                        ProducerName = "test-producer",
                        LastSequenceId = -1L)))

            let! (replayedSend: BaseCommand) = broker.ReadCommand()
            Expect.equal replayedSend.``type`` BaseCommand.Type.Send "The recovered producer should replay the queued send"
            Expect.equal replayedSend.Send.SequenceId originalSend.Send.SequenceId "Replay should preserve the original sequence id"
            do! replyReceipt broker replayedSend
            let! _ = sending.WaitAsync(testTimeout)
            Expect.isTrue broker.Connection.IsActive "Recovery must preserve the shared connection"
        }

        // sequenced: it replaces the logger that everything shares
        testSequenced <| testTask "A producer recovers when a cancellation stops its mailbox" {
            use broker = new BrokerConnection(clientConfig)
            let config = { producerConfig with BatchingEnabled = false; SendTimeout = TimeSpan.Zero }
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
            let original = Log.Logger
            try
                Log.Logger <- cancellingLogger original (fun message -> message.Contains "Flush requested")
                let flushing: Task<unit> = postAndAsyncReply producer.Mb ProducerMessage.Flush
                let! (failure: InvalidOperationException) = expectFailure<InvalidOperationException> flushing
                Expect.isTrue (failure.InnerException :? OperationCanceledException) "The request fails with what holds the cancellation"

                // As after any other failure of its mailbox, the producer closes at the broker and registers again. A
                // mailbox that ends cancelled would pass for one that was stopped, and leave the producer without it.
                let! (close: BaseCommand) = broker.ReadCommand()
                Expect.equal close.``type`` BaseCommand.Type.CloseProducer "Close the producer before re-registering"
                do! broker.Reply(
                    BaseCommand(
                        ``type`` = BaseCommand.Type.Success,
                        Success = CommandSuccess(RequestId = close.CloseProducer.RequestId)))
                let! (register: BaseCommand) = broker.ReadCommand()
                Expect.equal register.``type`` BaseCommand.Type.Producer "The producer should register again"
            finally
                Log.Logger <- original
        }

        testTask "A failed partial chunk send completes its request during recovery" {
            use broker = new BrokerConnection(clientConfig)
            let config =
                { producerConfig with
                    BatchingEnabled = false
                    ChunkingEnabled = true
                    SendTimeout = TimeSpan.Zero }
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
            let mutable clusterEnumerations = 0
            let replicationClusters =
                seq {
                    clusterEnumerations <- clusterEnumerations + 1
                    if clusterEnumerations = 2 then
                        raise (InvalidOperationException "replication clusters enumeration failed")
                    yield "cluster"
                }
            let payload = Array.zeroCreate<byte> (Commands.DEFAULT_MAX_MESSAGE_SIZE + 1)
            let message =
                (producer :> IProducer<byte[]>).NewMessage(payload)
                    .WithReplicateTo(replicationClusters)
            let sending =
                postAndAsyncReply producer.Mb (fun reply -> BeginSendMessage(struct(message, reply, false)))

            let! (firstChunk: BaseCommand) = broker.ReadCommand()
            Expect.equal firstChunk.``type`` BaseCommand.Type.Send "The first chunk should have been queued"
            let! (close: BaseCommand) = broker.ReadCommand()
            Expect.equal close.``type`` BaseCommand.Type.CloseProducer "Partial chunk construction should trigger recovery"
            Expect.equal clusterEnumerations 2 "Replication-cluster metadata should be built for both chunks"
            let! _ = expectFailure<InvalidOperationException> sending

            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = close.CloseProducer.RequestId)))
            let! (register: BaseCommand) = broker.ReadCommand()
            Expect.equal register.``type`` BaseCommand.Type.Producer "The producer should register again"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.ProducerSuccess,
                    ProducerSuccess = CommandProducerSuccess(
                        RequestId = register.Producer.RequestId,
                        ProducerName = "test-producer",
                        LastSequenceId = -1L)))

            let! (replayedChunk: BaseCommand) = broker.ReadCommand()
            Expect.equal replayedChunk.``type`` BaseCommand.Type.Send "The queued chunk should retain normal pending-send handling"
            do! replyReceipt broker replayedChunk
            let nextSending = enqueueMessage producer [| 2uy |]
            let! (nextSend: BaseCommand) = broker.ReadCommand()
            Expect.equal nextSend.``type`` BaseCommand.Type.Send "The producer should remain usable"
            do! replyReceipt broker nextSend
            let! _ = nextSending.WaitAsync(testTimeout)

            let closing = postAndAsyncReply producer.Mb ProducerMessage.Close
            let! (closeAfterRecovery: BaseCommand) = broker.ReadCommand()
            Expect.equal closeAfterRecovery.``type`` BaseCommand.Type.CloseProducer "The producer should close normally"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = closeAfterRecovery.CloseProducer.RequestId)))
            let! _ = closing.WaitAsync(testTimeout)
            Expect.isTrue broker.Connection.IsActive "Partial chunk recovery must preserve the shared connection"
        }

        testTask "Close queued during recovery fails retained sends before completing" {
            let clientConfig =
                { clientConfig with
                    InitialBackoffInterval = TimeSpan.FromMinutes(1.0)
                    MaxBackoffInterval = TimeSpan.FromMinutes(1.0) }
            use broker = new BrokerConnection(clientConfig)
            let config = { producerConfig with BatchingEnabled = false; SendTimeout = TimeSpan.Zero }
            let interceptor = new RecordingInterceptor()
            let mutable cleaned = 0
            let! producer =
                broker.StartProducer(config, ProducerInterceptors<byte[]>([| interceptor |]), fun _ -> cleaned <- cleaned + 1)
            let sending = enqueueMessage producer [| 1uy |]
            let! (send: BaseCommand) = broker.ReadCommand()
            Expect.equal send.``type`` BaseCommand.Type.Send "The send should await its broker receipt"
            crashMailbox producer
            let! (close: BaseCommand) = broker.ReadCommand()
            Expect.equal close.``type`` BaseCommand.Type.CloseProducer "Recovery should close the old broker registration"
            Expect.isFalse sending.IsCompleted "Recovery should retain the pending send"

            // Hold recovery at the broker until Close is queued; the long backoff keeps it ahead of re-registration.
            let closing = postAndAsyncReply producer.Mb ProducerMessage.Close
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = close.CloseProducer.RequestId)))
            let! result = closing.WaitAsync(testTimeout)
            match result with
            | Ok () -> ()
            | Error ex -> failtestf "Close should complete after recovery: %O" ex
            Expect.isTrue sending.IsFaulted "The retained send must fail before Close completes"
            let! _ = expectFailure<AlreadyClosedException> sending
            let! connected = (producer :> IProducer<byte[]>).IsConnected()
            Expect.isFalse connected "A queued Close must leave the producer closed"
            Expect.equal cleaned 1 "Close should clean up the producer exactly once"
            Expect.sequenceEqual interceptor.Events [ "failed"; "disposed" ] "Fail the retained send before disposing interceptors"
            expectTimersStopped producer
            let! _ = expectFailure<AlreadyClosedException> ((producer :> IProducer<byte[]>).GetStats())
            Expect.isTrue broker.Connection.IsActive "Closing the producer must preserve the shared connection"
        }

        testTask "Requests after an unrecoverable mailbox failure keep its cause" {
            use broker = new BrokerConnection(clientConfig)
            let config = { producerConfig with BatchingEnabled = false; SendTimeout = TimeSpan.Zero }
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
            // a terminated producer has nothing to recover, so a mailbox failure fails it
            let sending = enqueueMessage producer [| 1uy |]
            let! (send: BaseCommand) = broker.ReadCommand()
            Expect.equal send.``type`` BaseCommand.Type.Send "Expected the message to be sent"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.SendError,
                    SendError = CommandSendError(
                        ProducerId = send.Send.ProducerId,
                        SequenceId = send.Send.SequenceId,
                        Error = ServerError.TopicTerminatedError,
                        Message = "Topic terminated")))
            let! _ = expectFailure<TopicTerminatedException> sending
            crashMailbox producer

            let failedProducer = producer :> IProducer<byte[]>
            // GetStats still posts, so the stopped mailbox answers it
            let! (statsError: NotConnectedException) = expectFailure<NotConnectedException> (failedProducer.GetStats())
            Expect.isTrue (statsError.InnerException :? InvalidOperationException) "The stopped mailbox should report why the producer failed"
            // sends and flushes check the producer state before they post
            let! (sendError: NotConnectedException) =
                expectFailure<NotConnectedException> (task { return! failedProducer.SendAsync([| 1uy |]) })
            Expect.isTrue (sendError.InnerException :? InvalidOperationException) "A send should report why the producer failed"
            let! (flushError: NotConnectedException) =
                expectFailure<NotConnectedException> (task { return! failedProducer.FlushAsync() })
            Expect.isTrue (flushError.InnerException :? InvalidOperationException) "A flush should report why the producer failed"
            expectTimersStopped producer
        }

        testTask "Producer closes itself when its topic no longer exists" {
            use broker = new BrokerConnection(clientConfig)
            let config = { producerConfig with BatchingEnabled = false; SendTimeout = TimeSpan.Zero }
            let interceptor = new RecordingInterceptor()
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>([| interceptor |]), ignore)
            let sending = enqueueMessage producer [| 1uy |]
            let! (send: BaseCommand) = broker.ReadCommand()
            Expect.equal send.``type`` BaseCommand.Type.Send "Expected the message to be sent"

            // the topic was deleted, so the broker drops the producer and rejects it when it registers again
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.CloseProducer,
                    CloseProducer = CommandCloseProducer(ProducerId = %(producer :> IProducer<byte[]>).ProducerId, RequestId = 0UL)))
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.Producer "Expected the producer to register again"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Error,
                    Error = CommandError(
                        RequestId = command.Producer.RequestId,
                        Error = ServerError.TopicNotFound,
                        Message = "Topic does not exist")))

            // as in the Java client, it closes instead of reconnecting
            let! (pendingError: AlreadyClosedException) = expectFailure<AlreadyClosedException> sending
            Expect.isTrue (pendingError.InnerException :? TopicDoesNotExistException) "A pending send should report why the producer closed"
            let! _ =
                expectFailure<AlreadyClosedException> (task { return! (producer :> IProducer<byte[]>).SendAsync([| 2uy |]) })
            // the interceptors hear about the failed send before they are disposed, which is the last cleanup step
            do! interceptor.Disposed.WaitAsync(testTimeout)
            Expect.sequenceEqual interceptor.Events [ "failed"; "disposed" ] "Interceptors should be disposed after the pending send fails"
            expectTimersStopped producer
        }

        testTask "Failed close stops all timers and cleans up once" {
            use broker = new BrokerConnection(clientConfig)
            let encryptor =
                { new IMessageEncryptor with
                    member _.Encrypt _ = failwith "No messages should be encrypted"
                    member _.UpdateEncryptionKeys() = () }
            let config = { producerConfig with MessageEncryptor = Some encryptor }
            let mutable cleaned = 0
            let! producer = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, fun _ -> cleaned <- cleaned + 1)
            let timers = getTimers producer
            Expect.equal timers.Length 4 "Expected all four producer timers"
            for timer in timers do
                Expect.isTrue timer.Enabled "Timers should be running before close"

            let closing = (producer :> IProducer<byte[]>).DisposeAsync().AsTask()
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.CloseProducer "Expected close request"
            broker.Disconnect()
            let! (error: ConnectException) = expectFailure<ConnectException> closing
            Expect.equal error.Message "Disconnected." "Preserve the close failure"
            expectTimersStopped producer
            Expect.equal cleaned 1 "Producer must be removed from its owner's collection"
            do! (producer :> IProducer<byte[]>).DisposeAsync()
            Expect.equal cleaned 1 "Repeated disposal must not repeat cleanup"
            let! _ = expectFailure<AlreadyClosedException> ((producer :> IProducer<byte[]>).GetStats())
            return ()
        }

        testTask "Rejected close fails pending sends, blocked sends and flush, and deregisters the producer" {
            use broker = new BrokerConnection(clientConfig)
            let config =
                { producerConfig with
                    BatchingEnabled = false
                    SendTimeout = TimeSpan.Zero
                    MaxPendingMessages = 1
                    BlockIfQueueFull = true }
            let interceptor = new RecordingInterceptor()
            let! producer = broker.StartProducer(config, ProducerInterceptors<byte[]>([| interceptor |]), ignore)
            let sending = enqueueMessage producer [| 1uy |]
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.Send "First send should reach the connection"
            let blocked = enqueueMessage producer [| 2uy |]
            let flushing = postAndAsyncReply producer.Mb ProducerMessage.Flush
            let! _ = (producer :> IProducer<byte[]>).GetStats().WaitAsync(testTimeout)
            Expect.isFalse sending.IsCompleted "First send should await its receipt"
            Expect.isFalse blocked.IsCompleted "Second send should be blocked by the pending queue"
            Expect.isFalse flushing.IsCompleted "Flush should await the pending send"

            let closing = (producer :> IProducer<byte[]>).DisposeAsync().AsTask()
            do! broker.RejectClose()
            let! closeError = expectFailure<BrokerPersistenceException> closing
            for operation in [ sending :> Task; blocked :> Task; flushing :> Task ] do
                let! error = expectFailure<BrokerPersistenceException> operation
                Expect.isTrue (Object.ReferenceEquals(error, closeError)) "Pending work should receive the close failure"
            // as in the Java client, the blocked send hears about its failure too, before the interceptors are disposed
            Expect.sequenceEqual interceptor.Events [ "failed"; "failed"; "disposed" ] "Both sends should reach the interceptors"
            expectTimersStopped producer
            Expect.isTrue broker.Connection.IsActive "A rejected close must not dispose the shared connection"

            // Re-registering the same id succeeds only if the previous producer was removed.
            let registered = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
            broker.Connection.AddProducer(
                (producer :> IProducer<byte[]>).ProducerId,
                { AckReceived = ignore
                  TopicTerminatedError = ignore
                  RecoverChecksumError = ignore
                  RecoverNotAllowedError = ignore
                  ConnectionClosed = fun _ -> registered.SetResult() })
            broker.Disconnect()
            do! registered.Task.WaitAsync(testTimeout)
        }

        testTask "Close fails the batched sends through the interceptors" {
            for batchBuilder in [ BatchBuilder.Default; BatchBuilder.KeyBased ] do
                use broker = new BrokerConnection(clientConfig)
                let config =
                    { producerConfig with
                        BatchingEnabled = true
                        BatchingMaxPublishDelay = TimeSpan.FromHours(1.0)
                        BatchBuilder = batchBuilder
                        SendTimeout = TimeSpan.Zero }
                let interceptor = new RecordingInterceptor()
                let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>([| interceptor |]), ignore)
                let batched = enqueueMessage producer [| 1uy |]
                let! _ = (producer :> IProducer<byte[]>).GetStats().WaitAsync(testTimeout)
                Expect.isFalse batched.IsCompleted $"{batchBuilder}: the send should wait in the batch"

                let closing = (producer :> IProducer<byte[]>).DisposeAsync().AsTask()
                let! (command: BaseCommand) = broker.ReadCommand()
                Expect.equal command.``type`` BaseCommand.Type.CloseProducer $"{batchBuilder}: expected close request"
                do! broker.Reply(
                    BaseCommand(
                        ``type`` = BaseCommand.Type.Success,
                        Success = CommandSuccess(RequestId = command.CloseProducer.RequestId)))
                do! closing.WaitAsync(testTimeout)
                let! _ = expectFailure<AlreadyClosedException> batched
                // as in the Java client, discarding the batch fails each of its sends through the interceptors
                Expect.sequenceEqual interceptor.Events [ "failed"; "disposed" ] $"{batchBuilder}: the batched send should reach the interceptors"
        }

        testTask "Timed out close still stops the producer" {
            use broker = new BrokerConnection({ clientConfig with OperationTimeout = TimeSpan.FromSeconds(1.0) })
            let mutable cleaned = false
            let! producer = broker.StartProducer(producerConfig, ProducerInterceptors<byte[]>.Empty, fun _ -> cleaned <- true)
            let closing = (producer :> IProducer<byte[]>).DisposeAsync().AsTask()
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.CloseProducer "Leave the close request unanswered"
            let! (error: TimeoutException) = expectFailure<TimeoutException> closing
            Expect.stringContains error.Message "CloseProducer" "The broker request should time out"
            expectTimersStopped producer
            Expect.isTrue cleaned "Timed out close must still clean up the producer"
        }

        for batchBuilder in [ BatchBuilder.Default; BatchBuilder.KeyBased ] do
            testTask $"Rejected close fails buffered messages with {batchBuilder} batching" {
                use broker = new BrokerConnection(clientConfig)
                let config =
                    { producerConfig with
                        BatchBuilder = batchBuilder
                        BatchingMaxPublishDelay = TimeSpan.FromHours(1.0)
                        SendTimeout = TimeSpan.Zero }
                let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
                let first = enqueueMessage producer [| 1uy |]
                let second = enqueueMessage producer [| 2uy |]
                let! _ = (producer :> IProducer<byte[]>).GetStats().WaitAsync(testTimeout)
                Expect.isFalse first.IsCompleted "First message should remain buffered"
                Expect.isFalse second.IsCompleted "Second message should remain buffered"
                let closing = (producer :> IProducer<byte[]>).DisposeAsync().AsTask()
                do! broker.RejectClose()
                let! _ = expectFailure<BrokerPersistenceException> closing
                let! _ = expectFailure<BrokerPersistenceException> first
                let! _ = expectFailure<BrokerPersistenceException> second
                expectTimersStopped producer
            }

        testTask "Successful close waits for the broker before cleanup" {
            use broker = new BrokerConnection(clientConfig)
            let mutable cleaned = 0
            let! producer = broker.StartProducer(producerConfig, ProducerInterceptors<byte[]>.Empty, fun _ -> cleaned <- cleaned + 1)
            let closing = (producer :> IProducer<byte[]>).DisposeAsync().AsTask()
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.CloseProducer "Expected close request"
            Expect.isFalse closing.IsCompleted "Disposal must wait for the broker response"
            Expect.equal cleaned 0 "Do not clean up before the broker replies"
            Expect.isTrue (getTimers producer |> Array.exists _.Enabled) "Keep timers until the close response"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = command.CloseProducer.RequestId)))
            do! closing.WaitAsync(testTimeout)
            expectTimersStopped producer
            Expect.equal cleaned 1 "Successful close must clean up once"
            Expect.isTrue broker.Connection.IsActive "Successful close must preserve the shared connection"
        }

        testTask "Producer creation retries an error it can retry" {
            use broker = new BrokerConnection(clientConfig)
            let! (starting: Task<ProducerImpl<byte[]>>) = broker.CreateProducer(producerConfig, ProducerInterceptors<byte[]>.Empty, ignore)
            let! (first: BaseCommand) = broker.ReadCommand()
            Expect.equal first.``type`` BaseCommand.Type.Producer "Expected producer registration"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Error,
                    Error = CommandError(
                        RequestId = first.Producer.RequestId,
                        Error = ServerError.ServiceNotReady,
                        Message = "Service not ready")))

            // as in the Java client, it registers again within the operation timeout
            let! (second: BaseCommand) = broker.ReadCommand()
            Expect.equal second.``type`` BaseCommand.Type.Producer "Expected the producer to register again"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.ProducerSuccess,
                    ProducerSuccess = CommandProducerSuccess(
                        RequestId = second.Producer.RequestId,
                        ProducerName = "test-producer",
                        LastSequenceId = -1L)))
            let! (producer: ProducerImpl<byte[]>) = starting.WaitAsync(testTimeout)

            let closing = (producer :> IProducer<byte[]>).DisposeAsync().AsTask()
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.CloseProducer "Expected close request"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Success,
                    Success = CommandSuccess(RequestId = command.CloseProducer.RequestId)))
            do! closing.WaitAsync(testTimeout)
        }

        testTask "Producer creation fails at once on an error it can't retry" {
            use broker = new BrokerConnection(clientConfig)
            let! (starting: Task<ProducerImpl<byte[]>>) = broker.CreateProducer(producerConfig, ProducerInterceptors<byte[]>.Empty, ignore)
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.Producer "Expected producer registration"
            do! broker.Reply(
                BaseCommand(
                    ``type`` = BaseCommand.Type.Error,
                    Error = CommandError(
                        RequestId = command.Producer.RequestId,
                        Error = ServerError.AuthorizationError,
                        Message = "Not authorized")))
            let! _ = expectFailure<AuthorizationException> starting
            return ()
        }

        testTask "Producer creation fails on an error it can retry once the operation timeout has passed" {
            use broker = new BrokerConnection({ clientConfig with OperationTimeout = TimeSpan.FromSeconds(1.0) })
            let! (starting: Task<ProducerImpl<byte[]>>) = broker.CreateProducer(producerConfig, ProducerInterceptors<byte[]>.Empty, ignore)
            let! (command: BaseCommand) = broker.ReadCommand()
            Expect.equal command.``type`` BaseCommand.Type.Producer "Leave the registration unanswered"
            // the request times out once the operation timeout has passed, so it is not retried
            let! _ = expectFailure<TimeoutException> starting
            return ()
        }

        testSequenced <| testTask "A producer fails its sends when its connection handler stops" {
            use broker = new BrokerConnection(clientConfig)
            let config =
                { producerConfig with
                    ProducerName = "handler-failure-producer"
                    BatchingEnabled = false
                    SendTimeout = TimeSpan.Zero }
            let! (producer: ProducerImpl<byte[]>) = broker.StartProducer(config, ProducerInterceptors<byte[]>.Empty, ignore)
            // a send the broker doesn't acknowledge, and that no send timeout ends
            let sending = enqueueMessage producer [| 1uy |]
            let! (send: BaseCommand) = broker.ReadCommand()
            Expect.equal send.``type`` BaseCommand.Type.Send "The message is sent"

            let original = Log.Logger
            try
                // the producer's connection handler fails wherever it deals with the closed connection
                Log.Logger <-
                    FailingLogger(original, fun message ->
                        message.Contains "handler-failure-producer" && message.Contains "ConnectionHandler")
                broker.Disconnect()

                // nothing connects the producer again, so its sends must not wait for that
                let! _ = expectFailure<NotConnectedException> sending
                let! _ = expectFailure<NotConnectedException> (enqueueMessage producer [| 2uy |])
                return ()
            finally
                Log.Logger <- original
        }
    ]
