namespace Pulsar.Client.Internal

open System
open System.Buffers
open System.IO
open Pulsar.Client.Api
open Pulsar.Client.Common
open ComponentAce.Compression.Libs.zlib
open K4os.Compression.LZ4
open Snappier
open ZstdNet

type ICompressionCodec =
    abstract member Encode: src:MemoryStream -> MemoryStream
    abstract member Decode: uncompressedSize:int * src:MemoryStream -> MemoryStream
    abstract member Decode: uncompressedSize:int * src:byte[] * payloadLength: int -> byte[]

module internal CompressionCodec =

    type ZLibCompression() =
        let encode (payload: MemoryStream) =
            use input = payload
            let output = MemoryStreamManager.GetStream("zlibEncode")
            try
                use encoder = new ZOutputStream(output, level = zlibConst.Z_DEFAULT_COMPRESSION, leaveOpen = true)
                encoder.Write(input.ToArray(), 0, int input.Length)
                encoder.Finish()
                output
            with _ ->
                output.Dispose()
                reraise()

        let decode (size: int) (bytes: byte[]) length =
            let output = MemoryStreamManager.GetStream("zlibDecode", size)
            try
                use decoder = new ZOutputStream(output, leaveOpen = true)
                decoder.Write(bytes, 0, length)
                // Older producers took the payload after Z_SYNC_FLUSH, before finishing the stream.
                let syncFlushed =
                    length >= 4 && bytes[length-4] = 0uy && bytes[length-3] = 0uy &&
                    bytes[length-2] = 255uy && bytes[length-1] = 255uy
                if syncFlushed || (length = 0 && size = 0) then
                    decoder.End()
                else
                    decoder.Finish()
                if output.Length <> int64 size then
                    raise (InvalidDataException("Unexpected uncompressed ZLib payload size"))
                output
            with _ ->
                output.Dispose()
                reraise()

        interface ICompressionCodec with
            member this.Encode src = encode src
            member this.Decode (size, src) =
                use input = src
                decode size (input.ToArray()) (int input.Length)
            member this.Decode (size, src, payloadLength) =
                use output = decode size src payloadLength
                output.ToArray()

    type LZ4Compression() =
        interface ICompressionCodec with
            member this.Encode payload =
                let target = LZ4Codec.MaximumOutputSize (int payload.Length) |> ArrayPool.Shared.Rent
                try
                    let sourceSpan = payload.ToArray().AsSpan()
                    let targetSpan = target.AsSpan()
                    let count = LZ4Codec.Encode(sourceSpan, targetSpan)
                    let ms = MemoryStreamManager.GetStream("lz4Encode")
                    ms.Write(targetSpan.Slice(0, count))
                    ms
                finally
                    payload.Dispose()
                    target |> ArrayPool.Shared.Return
            member this.Decode (uncompressedSize, payload) =
                let target: byte[] = uncompressedSize |> ArrayPool.Shared.Rent
                try
                    LZ4Codec.Decode(payload.ToArray(), 0, int payload.Length, target, 0, uncompressedSize) |> ignore
                    let ms = MemoryStreamManager.GetStream("lz4Decode", uncompressedSize)
                    ms.Write(target, 0, uncompressedSize)
                    ms
                finally
                    payload.Dispose()
                    target |> ArrayPool.Shared.Return
            member this.Decode (uncompressedSize, bytes, payloadLength) =
                let target = Array.zeroCreate uncompressedSize
                LZ4Codec.Decode(bytes, 0, payloadLength, target, 0, target.Length) |> ignore
                target

    type SnappyCompression() =
        interface ICompressionCodec with
            member this.Encode payload =
                let length = (int payload.Length)
                let target: byte[] = Snappy.GetMaxCompressedLength length |> ArrayPool.Shared.Rent
                try
                    let sourceArray = payload.ToArray()
                    let targetSpan = target.AsSpan()
                    let count = Snappy.Compress(sourceArray, targetSpan)
                    let ms = MemoryStreamManager.GetStream("SnappyEncode")
                    ms.Write(targetSpan.Slice(0, count))
                    ms
                finally
                    payload.Dispose()
                    target |> ArrayPool.Shared.Return
            member this.Decode (uncompressedSize, payload) =
                let target: byte[] = uncompressedSize |> ArrayPool.Shared.Rent
                try
                    Snappy.Decompress(payload.ToArray(), target) |> ignore
                    let ms = MemoryStreamManager.GetStream("SnappyDecode", uncompressedSize)
                    ms.Write(target, 0, uncompressedSize)
                    ms
                finally
                    payload.Dispose()
                    target |> ArrayPool.Shared.Return
            member this.Decode (uncompressedSize, bytes, payloadLength) =
                let target = Array.zeroCreate uncompressedSize
                Snappy.Decompress(bytes.AsSpan().Slice(0, payloadLength), target.AsSpan()) |> ignore
                target

    type ZstdCompression() =
        interface ICompressionCodec with
            member this.Encode payload =
                let target: byte[] = Compressor.GetCompressBound(int payload.Length) |> ArrayPool.Shared.Rent
                let zstdCompressor = new Compressor()
                try
                    let sourceSpan = payload.ToArray().AsSpan()
                    let count = zstdCompressor.Wrap(sourceSpan, target)
                    let ms = MemoryStreamManager.GetStream("ZstdDecode")
                    ms.Write(target.AsSpan(0, count))
                    ms
                finally
                    zstdCompressor.Dispose()
                    payload.Dispose()
                    target |> ArrayPool.Shared.Return
            member this.Decode (uncompressedSize, payload) =
                let target: byte[] = uncompressedSize |> ArrayPool.Shared.Rent
                let zstdDecompressor = new Decompressor()
                try
                    let sourceSpan = payload.ToArray().AsSpan()
                    zstdDecompressor.Unwrap(sourceSpan, target, false) |> ignore
                    let ms = MemoryStreamManager.GetStream("ZstdDecode", uncompressedSize)
                    ms.Write(target, 0, uncompressedSize)
                    ms
                finally
                    zstdDecompressor.Dispose()
                    payload.Dispose()
                    target |> ArrayPool.Shared.Return
            member this.Decode (uncompressedSize, bytes, payloadLength) =
                use zstdDecompressor = new Decompressor()
                zstdDecompressor.Unwrap(ArraySegment<byte>(bytes, 0, payloadLength), uncompressedSize)

    let zlibCompression = lazy(ZLibCompression() :> ICompressionCodec)
    let lz4Compression = lazy(LZ4Compression() :> ICompressionCodec)
    let snappyCompression = lazy(SnappyCompression() :> ICompressionCodec)
    let zstdCompression = lazy(ZstdCompression() :> ICompressionCodec)
    let noCompression = lazy {
        new ICompressionCodec with
            member this.Encode bytes = bytes
            member this.Decode (uncompressedSize, bytes) = bytes
            member this.Decode (uncompressedSize, bytes, payloadLength) =  bytes |> Array.take payloadLength
    }


    let get = function
        | CompressionType.ZLib -> zlibCompression.Value
        | CompressionType.LZ4 -> lz4Compression.Value
        | CompressionType.Snappy -> snappyCompression.Value
        | CompressionType.ZStd -> zstdCompression.Value
        | CompressionType.None -> noCompression.Value
        | unknown -> raise(NotSupportedException <| sprintf "Compression codec '%A' not supported." unknown)