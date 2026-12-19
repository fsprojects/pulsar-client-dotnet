module Pulsar.Client.Otel.OTelProducerInterceptor

open System
open System.Collections.Concurrent
open System.Collections.Generic
open System.Diagnostics
open Microsoft.Extensions.Logging
open OpenTelemetry
open Pulsar.Client.Api
open OpenTelemetry.Context.Propagation

//https://github.com/open-telemetry/opentelemetry-dotnet/blob/main/src/OpenTelemetry.Api/README.md#instrumenting-a-libraryapplication-with-net-activity-api
// The names of the activity and of its tags are those of the OpenTelemetry semantic conventions for messaging:
// https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/
// An activity that no receipt ended says why in `messaging.pulsar.acknowledgment.type`. The conventions have no name
// for that: it is the name under which the Java client says how a consumed message was acknowledged.
type OTelProducerInterceptor<'T>(sourceName: string, log: ILogger) =
    let Propagator = Propagators.DefaultTextMapPropagator
    static let prefix = "OtelProducerInterceptor:"
    static let activityKey = "traceparent"
    static let traceStateKey = "tracestate"
    let activitySource = new ActivitySource(sourceName)
    let cache = ConcurrentDictionary<string,Activity>()
    // A message can have these properties already, as one has whose properties are copied from a consumed message.
    // They are replaced, which is what a propagator expects of its setter.
    let setter =
        Action<Dictionary<string,string>,string,string>
            (fun msg key value -> msg.[key] <- value)

    // Ending an activity makes the one that was current where it started the current one of whoever ends it. For
    // the activity of a send that is the producer's loop, or whoever disposes the interceptor, which would go on in
    // the activity of the application that sent the message. So what is current is left as it is, unless it is the
    // activity that ends: then its parent takes its place, as it does when any current activity ends. That is set
    // here as well, as a listener that throws while the activity ends keeps the activity from doing it, and the one
    // that has ended would stay current.
    let endActivity (activity: Activity) =
        let current = Activity.Current
        let next = if obj.ReferenceEquals(current, activity) then activity.Parent else current
        try
            activity.Dispose()
        finally
            // one that has ended can't be made current again
            Activity.Current <- if isNull next || next.IsStopped then null else next

    let addToCache activityId activity =
        match cache.TryAdd(activityId, activity) with
        | true ->
            ()
        | _ ->
            activity.SetTag("messaging.pulsar.acknowledgment.type", "duplicate")
            |> endActivity
            log.LogWarning("{0} Duplicate activity detected", prefix)

    // Sets a trace on the properties of a message that is sent. False if the propagator has set none.
    let setTrace (context: ActivityContext) (properties: Dictionary<string,string>) =
        // A message can have a trace already, as one has whose properties are copied from a consumed
        // message. It is removed before the propagator sets that of this send: the propagator sets a
        // trace state only if this send has one, so that of the other trace would go out with this
        // one, and a propagator that sets nothing would leave the other trace to be taken for this one.
        properties.Remove activityKey |> ignore
        properties.Remove traceStateKey |> ignore
        Propagator.Inject(PropagationContext(context, Baggage.Current), properties, setter)
        properties.ContainsKey activityKey

    // A message whose send gets no activity goes out with the trace of the current one. That can be the activity of
    // another send of this interceptor, which stays current for the interceptors that come after this one, and so
    // for a message that one of them sends. The receipt for a message finds the activity of its send by the
    // `traceparent` of that activity, so the receipt for a second message that had it would end the activity of the
    // first. Such a message gets the trace of the activity that the other send started in, if there is one.
    let rec notOfSend (activity: Activity) =
        if isNull activity || not (obj.ReferenceEquals(activity.Source, activitySource)) then
            activity
        else
            notOfSend activity.Parent

    interface IProducerInterceptor<'T> with
        member this.BeforeSend(producer, message) =
            let mutableDict =  Dictionary<string,string>(message.Properties.Count)
            message.Properties
            |> Seq.iter (fun (KeyValue kv) -> mutableDict.Add kv)


            let activity =
                activitySource.StartActivity("send " + producer.Topic, ActivityKind.Producer)

            if isNull activity then
                // The activity above is null if there are no listeners interested in it, and also for a send within
                // an activity that the sampler of a tracer provider didn't take. The message then goes out with the
                // trace of the current activity, if there is one, as in the example below: without a trace in it,
                // whoever consumes the message starts one of their own for it, and samples that one by themselves.
                // There is no activity here to end with the receipt for the message.
                match notOfSend Activity.Current with
                | null ->
                    message
                | current ->
                    if setTrace current.Context mutableDict then
                        message.WithProperties(mutableDict)
                    else
                        message // no trace was set, so the message goes out as it is
            else
                activity
                    .SetTag("messaging.system.name", "pulsar")
                    .SetTag("messaging.destination.name", producer.Topic)
                    .SetTag("messaging.operation.name", "send")
                    .SetTag("messaging.client.id", $"{producer.Name} - {producer.ProducerId}")
                    |> ignore
                //https://github.com/open-telemetry/opentelemetry-dotnet/blob/a25741030f05c60c85be102ce7c33f3899290d49/examples/MicroserviceExample/Utils/Messaging/MessageSender.cs#L102
                // The trace of the send goes into the message whether the activity is recorded or not. One that is
                // not recorded (IsAllDataRequested is false, the same as Span.IsRecording) is of a trace that the
                // sampler didn't take, which whoever consumes the message learns only from the message: without a
                // trace in it, they start one of their own for it, and sample that one by themselves.
                if not (setTrace activity.Context mutableDict) then
                    log.LogWarning("activityKey {0} is missing in dictionary. Check if OTEL propagators are configured correctly.", activityKey)
                    // nothing in the message tells its receipt which activity to end, so the activity ends here
                    activity.SetTag("messaging.pulsar.acknowledgment.type", "not_propagated")
                    |> endActivity
                    message // OTEL listeners are not configured correctly, so return message as is
                else
                    // recorded or not, the activity ends with the receipt for the message
                    addToCache mutableDict.[activityKey] activity
                    message.WithProperties(mutableDict)

        member this.Dispose() =
            // Ending an activity runs the code of its listeners, and what one of them throws must not leave the rest
            // open, nor the activity source undisposed.
            try
                for KeyValue(_, activity) in cache do
                    try
                        activity.SetTag("messaging.pulsar.acknowledgment.type", "interceptor_stopped")
                        |> endActivity
                    with ex ->
                        log.LogError(ex, "{0} failed to end an open activity", prefix)
            finally
                cache.Clear()
                activitySource.Dispose()
            log.LogInformation("{0} Closed", prefix)

        member this.Eligible _ = true

        member this.OnSendAcknowledgement(_, builder, messageId, exn) =
            match builder.Properties.TryGetValue(activityKey) with
            | true, activityId ->
                match cache.TryRemove(activityId) with
                | true, activity ->
                    // a failed send has no message id
                    if not (isNull (box messageId)) then
                        activity.SetTag("messaging.message.id", string messageId) |> ignore
                    match exn with
                    | null ->
                        // the status of an activity that ended without an error is left unset
                        endActivity activity
                    |  _ ->
                        //https://opentelemetry.io/docs/specs/semconv/general/recording-errors/
                        activity
                            .SetStatus(ActivityStatusCode.Error, exn.Message)
                            .SetTag("error.type", exn.GetType().FullName)
                            |> ignore
                        if activity.IsAllDataRequested then
                            activity.AddException exn |> ignore
                        endActivity activity
                | _ ->
                    // Not a warning, as the consumer interceptor has it: a message whose send got no activity
                    // carries the trace of the activity that was current, which is not one of this interceptor.
                    log.LogDebug("{0} Can't find start of activity for msgId={1}", prefix, messageId)
            | _ ->
                log.LogDebug("{0} activity id is missing for msgId={1}", prefix, messageId)
