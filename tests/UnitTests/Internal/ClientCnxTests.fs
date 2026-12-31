module Pulsar.Client.UnitTests.Internal.ClientCnxTests

open System
open System.IO
open System.IO.Pipelines
open System.Net
open System.Threading.Tasks
open Expecto
open Pipelines.Sockets.Unofficial
open Pulsar.Client.Api
open Pulsar.Client.Common
open Pulsar.Client.Internal

[<Tests>]
let tests =
    testList "ClientCnx" [
        testTask "Aborting the socket before CONNECTED fails the pending handshake" {
            let endpoint = DnsEndPoint("localhost", 6650)
            let broker = { LogicalAddress = LogicalAddress endpoint; PhysicalAddress = PhysicalAddress endpoint }
            let pipe = Pipe()
            let connection =
                { Input = pipe.Reader
                  Output = Stream.Null
                  Dispose = fun () -> pipe.Reader.Complete() }
            let handshake = TaskCompletionSource<ClientCnx>(TaskCreationOptions.RunContinuationsAsynchronously)
            let unregistered = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
            ClientCnx(PulsarClientConfiguration.Default, broker, connection, Commands.DEFAULT_MAX_MESSAGE_SIZE,
                      handshake, fun _ -> unregistered.SetResult(())) |> ignore

            pipe.Writer.Complete(ConnectionAbortedException())
            do! unregistered.Task.WaitAsync(TimeSpan.FromSeconds(5))

            Expect.isTrue handshake.Task.IsFaulted "Unregistering the connection must release handshake waiters"
            Expect.isTrue (handshake.Task.Exception.InnerException :? ConnectException) "Expected a connection failure"
        }
    ]
