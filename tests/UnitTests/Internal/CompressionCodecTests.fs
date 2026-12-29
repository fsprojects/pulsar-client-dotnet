module Pulsar.Client.UnitTests.Internal.CompressionCodecTests

open Pulsar.Client.Common
open Pulsar.Client.Internal
open Expecto
open Expecto.Flip
open System.Text
open System.IO

[<Tests>]
let tests =

    let createCodec codecType = codecType |> CompressionCodec.get

    let encoding = Encoding.UTF8

    let getBytes (message : string) = message |> encoding.GetBytes

    let getString (bytes : byte[]) = bytes |> encoding.GetString

    let hello = "Hello"
    let helloNone = hello |> getBytes
    let helloZLib = System.Convert.FromBase64String "eJzySM3JyQcAAAD//w=="
    let helloLZ4 = System.Convert.FromBase64String "UEhlbGxv"
    let helloSnappy = System.Convert.FromBase64String "BRBIZWxsbw=="
    let helloZStd = System.Convert.FromBase64String "KLUv/SAFKQAASGVsbG8="

    let testEncode compressionType expectedBytes =
        let codec = compressionType |> createCodec
        let encoded = hello |> getBytes |> codec.Encode
        Expect.isTrue "" (encoded = expectedBytes)

    let testDecode compressionType encodedBytes =
        let uncompressedSize = helloNone.Length
        let codec = compressionType |> createCodec
        let decoded = codec.Decode(uncompressedSize, encodedBytes) |> getString
        decoded |> Expect.equal "" hello

    testList "CompressionCodec" [

        test "None encoding returns same data" {
            helloNone |> testEncode CompressionType.None
        }

        test "None decoding returns same data" {
            helloNone |> testDecode CompressionType.None
        }

        test "ZLib writes a complete stream readable by other clients" {
            let codec = createCodec CompressionType.ZLib
            let bytes = codec.Encode(helloNone)
            use encoded = new MemoryStream(bytes)
            use reader = new Compression.ZLibStream(encoded, Compression.CompressionMode.Decompress)
            use output = new MemoryStream()
            reader.CopyTo(output)
            output.ToArray() |> Expect.sequenceEqual "" helloNone
            bytes[bytes.Length - 4..] |> Expect.sequenceEqual "Adler-32" [|5uy; 140uy; 1uy; 245uy|]
        }

        test "ZLib reads legacy sync-flushed messages and chunk buffers" {
            helloZLib |> testDecode CompressionType.ZLib
            let codec = createCodec CompressionType.ZLib
            let padded = Array.append helloZLib [|42uy|]
            codec.Decode(helloNone.Length, padded, helloZLib.Length)
            |> Expect.sequenceEqual "" helloNone
            codec.Decode(0, [||], 0) |> Expect.isEmpty ""
            Expect.throws "" (fun () -> codec.Decode(6, padded, helloZLib.Length) |> ignore)
        }

        test "ZLib reads 32 KiB sync-flushed payloads across output buffers" {
            let codec = createCodec CompressionType.ZLib
            let payload = Array.init (32 * 1024) byte
            use output = new MemoryStream()
            use writer = new Compression.ZLibStream(output, Compression.CompressionMode.Compress)
            writer.Write(payload, 0, payload.Length)
            writer.Flush()
            let bytes = output.ToArray()
            let decoded = codec.Decode(payload.Length, bytes)
            decoded |> Expect.sequenceEqual "Regular message" payload
            codec.Decode(payload.Length, bytes, bytes.Length)
            |> Expect.sequenceEqual "Chunked message" payload
        }

        test "ZLib round-trips a complete stream" {
            let codec = createCodec CompressionType.ZLib
            let bytes = codec.Encode(helloNone)
            let decoded = codec.Decode(helloNone.Length, bytes)
            decoded |> Expect.sequenceEqual "Regular message" helloNone
            codec.Decode(helloNone.Length, bytes, bytes.Length)
            |> Expect.sequenceEqual "Chunked message" helloNone
        }

        test "ZLib rejects truncated streams and invalid checksums" {
            let codec = createCodec CompressionType.ZLib
            let bytes = codec.Encode(helloNone)
            let decode length = codec.Decode(helloNone.Length, bytes, length) |> ignore
            Expect.throws "" (fun () -> decode (bytes.Length - 2))
            bytes[bytes.Length - 1] <- bytes[bytes.Length - 1] ^^^ 1uy
            Expect.throws "" (fun () -> decode bytes.Length)
        }

        test "Codec should make LZ4 encoding" {
            helloLZ4 |> testEncode CompressionType.LZ4
        }

        test "Codec should make LZ4 decoding" {
            helloLZ4 |> testDecode CompressionType.LZ4
        }

        test "Codec should make Snappy encoding" {
            helloSnappy |> testEncode CompressionType.Snappy
        }

        test "Codec should make Snappy decoding" {
            helloSnappy |> testDecode CompressionType.Snappy
        }

        test "Codec should make ZStd encoding" {
            helloZStd |> testEncode CompressionType.ZStd
        }

        test "Codec should make ZStd decoding" {
            helloZStd |> testDecode CompressionType.ZStd
        }
    ]