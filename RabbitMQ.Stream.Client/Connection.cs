// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace RabbitMQ.Stream.Client
{
    internal static class ConnectionClosedReason
    {
        public const string Normal = "TCP connection closed normal";
        public const string Unexpected = "TCP connection closed unexpected";
        public const string TooManyHeartbeatsMissing = "TCP connection closed by too many heartbeats missing";
    }

    public class Connection : IDisposable
    {
        private readonly Socket socket;
        private readonly PipeWriter writer;
        private readonly PipeReader reader;
        private readonly Task _incomingFramesTask;
        private readonly Func<Memory<byte>, Task> commandCallback;
        private readonly Func<string, Task> closedCallback;
        private readonly SemaphoreSlim _writeLock = new SemaphoreSlim(1, 1);
        private int numFrames;
        private string _closedReason = ConnectionClosedReason.Unexpected;
        private bool _disposedValue;
        private readonly ILogger _logger;

        // this is used to cancel the socket and the reader/write operations tasks
        private readonly CancellationTokenSource _cancelTokenSource = new();
        private CancellationToken Token => _cancelTokenSource.Token;

        internal int NumFrames => numFrames;
        internal string ClientId { get; set; }
        public bool IsClosed => !socket.Connected;

        public void UpdateCloseStatus(string reason)
        {
            _closedReason = reason;
        }

        private static System.IO.Stream MaybeTcpUpgrade(NetworkStream networkStream, SslOption sslOption)
        {
            return sslOption is { Enabled: false } ? networkStream : SslHelper.TcpUpgrade(networkStream, sslOption);
        }

        private Connection(Socket socket, Func<Memory<byte>, Task> callback,
            Func<string, Task> closedCallBack, SslOption sslOption, ILogger logger)
        {
            _logger = logger;
            this.socket = socket;

            commandCallback = callback;
            closedCallback = closedCallBack;
            var networkStream = new NetworkStream(socket);
            var stream = MaybeTcpUpgrade(networkStream, sslOption);
            reader = PipeReader.Create(stream, new StreamPipeReaderOptions(leaveOpen: true));
            writer = PipeWriter.Create(stream, new StreamPipeWriterOptions(leaveOpen: true));

            // ProcessIncomingFrames is dropped as soon as the connection is closed
            // no need to stop it manually when the connection is closed
            _incomingFramesTask = Task.Run(ProcessIncomingFrames);
        }

        // Can be called more than once and by more than one thread: by the user, by the heartbeat and by
        // ProcessIncomingFrames, when it handles the close response.
        // The socket is closed once all concurrent calls have returned.
        //
        // Do not complete the reader here. PipeReader is not thread-safe: completing it while
        // ProcessIncomingFrames uses or completes it can return the same buffer twice to
        // ArrayPool<byte>.Shared, and then two unrelated users of the pool overwrite each other's data.
        // The cancellation ends ProcessIncomingFrames after the frame it is handling, and that completes the reader.
        // The writer needs no completion: WriteCommand passes its own buffer to WriteAsync, so the writer
        // holds no pooled buffer, and it does not own the stream (leaveOpen).
        internal void Close()
        {
            try
            {
                _cancelTokenSource.Cancel();
            }
            finally
            {
                socket.Close();
            }
        }

        private static void ApplySocketOptions(Socket socket, SocketOptions options)
        {
            if (options == null)
            {
                socket.NoDelay = true;
                socket.SendBufferSize *= SocketOptions.DefaultBufferSizeMultiplier;
                socket.ReceiveBufferSize *= SocketOptions.DefaultBufferSizeMultiplier;
                return;
            }

            socket.NoDelay = options.NoDelay;
            socket.SendBufferSize = options.SendBufferSize ?? socket.SendBufferSize * SocketOptions.DefaultBufferSizeMultiplier;
            socket.ReceiveBufferSize = options.ReceiveBufferSize ?? socket.ReceiveBufferSize * SocketOptions.DefaultBufferSizeMultiplier;
            if (options.LingerOption != null)
            {
                socket.LingerState = options.LingerOption;
            }
        }

        public static async Task<Connection> Create(EndPoint endpoint, Func<Memory<byte>, Task> commandCallback,
            Func<string, Task> closedCallBack, SslOption sslOption, ILogger logger,
            SocketOptions socketOptions = null)
        {
            var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
            ApplySocketOptions(socket, socketOptions);

            try
            {
                await socket.ConnectAsync(endpoint).ConfigureAwait(false);
            }
            catch (SocketException ex)
            {
                switch (endpoint)
                {
                    case IPEndPoint ipEndPoint:
                        ex.Data.Add("Address", ipEndPoint.Address);
                        ex.Data.Add("Port", ipEndPoint.Port);
                        throw;
                    case DnsEndPoint dnsEndPoint:
                        ex.Data.Add("Host", dnsEndPoint.Host);
                        ex.Data.Add("Port", dnsEndPoint.Port);
                        throw;
                    default:
                        throw;
                }
            }

            return new Connection(socket, commandCallback, closedCallBack, sslOption, logger);
        }

        public async ValueTask<bool> Write<T>(T command) where T : struct, ICommand
        {
            await WriteCommand(command).ConfigureAwait(false);
            // we return true to indicate that the command was written
            // In this PR https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/220
            // we made all WriteCommand async so await is enough to indicate that the command was written
            // We decided to keep the return value to avoid a breaking change
            return true;
        }

        private async Task WriteCommand<T>(T command) where T : struct, ICommand
        {
            if (Token.IsCancellationRequested)
            {
                throw new OperationCanceledException("Token Cancellation Requested Connection");
            }

            if (!socket.Connected)
            {
                throw new InvalidOperationException("Connection is closed");
            }

            // Only one thread should be able to write to the output pipeline at a time.
            await _writeLock.WaitAsync(Token).ConfigureAwait(false);
            try
            {
                const int dataLengthInfoBytes = 4; // for info about data size
                var size = command.SizeNeeded;
                var fullSize = dataLengthInfoBytes + size;

                var mem = ArrayPool<byte>.Shared.Rent(fullSize);
                try
                {
                    WireFormatting.WriteUInt32(mem, (uint)size);
                    var written = command.Write(mem.AsSpan(dataLengthInfoBytes, size));
                    Debug.Assert(size == written);
                    await writer.WriteAsync(new ReadOnlyMemory<byte>(mem, 0, fullSize), Token).ConfigureAwait(false);
                    await writer.FlushAsync(Token).ConfigureAwait(false);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(mem);
                }
            }
            finally
            {
                _writeLock.Release();
            }
        }

        private async Task ProcessIncomingFrames()
        {
            Exception caught = null;
            try
            {
                while (socket.Connected)
                {
                    if (!reader.TryRead(out var result))
                    {
                        result = await reader.ReadAsync(Token).ConfigureAwait(false);
                    }

                    var buffer = result.Buffer;
                    if (buffer.Length == 0)
                    {
                        _logger?.LogDebug("TCP Connection Closed!");
                        // We're not going to receive any more bytes from the connection.
                        break;
                    }

                    // Let's try to read some frames!
                    while (TryReadFrame(ref buffer, out var frame) && socket.Connected)
                    {
                        // Let's rent some memory to copy the frame from the network stream. This memory will be reclaimed once the frame has been handled.

                        var memory =
                            ArrayPool<byte>.Shared.Rent((int)frame.Length).AsMemory(0, (int)frame.Length);
                        frame.CopyTo(memory.Span);

                        await commandCallback(memory).ConfigureAwait(false);
                        numFrames += 1;
                    }

                    if (socket.Connected)
                    {
                        reader.AdvanceTo(buffer.Start, buffer.End);
                    }
                }
            }
            catch (OperationCanceledException e)
            {
                caught = e;
                // We don't need to log as error this exception
                // It is raised when the socket is closed due of cancellation token 
                // from the producer or consumer class
                // we leave it as debug to avoid noise in the logs
                _logger?.LogDebug("Operation Canceled Exception. TCP Connection Closed");
            }
            catch (Exception e)
            {
                caught = e;
                // The exception is needed mostly to raise the 
                // closedCallback event.
                // It is useful to trace the error, but at this point
                // the socket is closed maybe not in the correct way
                if (socket.Connected)
                {
                    _logger?.LogError(e, "Error reading the socket");
                }
            }
            finally
            {
                _logger?.LogDebug(
                    "TCP Connection Closed ClientId: {ClientId}, Reason {Reason}. IsCancellationRequested {Token} ",
                    ClientId, _closedReason, Token.IsCancellationRequested);
                // Mark the PipeReader as complete
                await reader.CompleteAsync(caught).ConfigureAwait(false);
                if (closedCallback != null)
                {
                    // that's mandatory for the ReliableProducer / ReliableConsumer
                    // to deal with the connection closed. Null callback won't raise the event
                    await closedCallback(_closedReason).ConfigureAwait(false);
                }
                else
                {
                    _logger?.LogWarning("Connection: Closed callback is null. ClientId: {ClientId}", ClientId);
                }
            }
        }

        private static bool TryReadFrame(ref ReadOnlySequence<byte> buffer, out ReadOnlySequence<byte> frame)
        {
            // Do we have enough bytes in the buffer to begin parsing a frame?

            if (buffer.Length > 4)
            {
                // Let's see how big the next frame is
                WireFormatting.ReadUInt32(buffer, out var frameSize);
                if (buffer.Length >= 4 + frameSize)
                {
                    // We have enough bytes in the buffer to read a whole frame so let's read it
                    frame = buffer.Slice(4, frameSize);

                    // Let's slice the buffer at the end of the current frame
                    buffer = buffer.Slice(frame.End);
                    return true;
                }
            }

            frame = ReadOnlySequence<byte>.Empty;
            return false;
        }

        public void Dispose()
        {
            if (!_disposedValue)
            {
                try
                {
                    if (!_incomingFramesTask.Wait(Consts.MidWait))
                    {
                        _logger?.LogWarning("ProcessIncomingFrames reader task did not exit in {MidWait}",
                            Consts.MidWait);
                    }
                }
                finally
                {
                    _disposedValue = true;
                }
            }

            GC.SuppressFinalize(this);
        }
    }
}
