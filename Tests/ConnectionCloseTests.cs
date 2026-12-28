// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Collections.Concurrent;
using System.Diagnostics.Tracing;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using Xunit;

namespace Tests
{
    public class ConnectionCloseTests
    {
        /// <summary>
        /// Close() can run on two threads and at the same time as the end of the read loop.
        /// No buffer may go back to ArrayPool.Shared twice, otherwise two users of the pool share it
        /// and consumers see "CRC32 does not match". No broker needed. See issue #514.
        /// </summary>
        [Fact]
        public async Task CloseShouldNotReturnABufferTwiceToTheArrayPool()
        {
            const int Workers = 8;
            const int ConnectionsPerWorker = 1000;
            using var pool = new ArrayPoolListener();

            await Task.WhenAll(Enumerable.Range(0, Workers).Select(_ => Task.Run(async () =>
            {
                using var server = new TcpListener(IPAddress.Loopback, 0);
                server.Start();
                for (var i = 0; i < ConnectionsPerWorker; i++)
                {
                    var accept = server.AcceptSocketAsync();
                    var connection = await Connection.Create(server.LocalEndpoint, _ => Task.CompletedTask,
                        _ => Task.CompletedTask, new SslOption(), null,
                        new RabbitMQ.Stream.Client.SocketOptions { LingerOption = new LingerOption(true, 0) });
                    using var peer = await accept;
                    // an incomplete frame, so the reader keeps a buffer
                    await peer.SendAsync(new byte[] { 0, 0 });

                    await Task.WhenAll(Task.Run(connection.Close), Task.Run(connection.Close));
                    connection.Dispose();
                    Assert.True(connection.IsClosed);
                }
            })));

            Assert.True(pool.Returns > 0, "no ArrayPool events received, the test checks nothing");
            Assert.Equal(0, pool.DoubleReturns);
        }

        /// <summary>
        /// While a frame is handled, the read loop still uses the buffer of the reader.
        /// Close() must not give that buffer back to ArrayPool.Shared: only the read loop may do it.
        /// </summary>
        [Fact]
        public async Task CloseShouldNotReturnTheBufferTheReadLoopIsUsing()
        {
            using var pool = new ArrayPoolListener();
            using var server = new TcpListener(IPAddress.Loopback, 0);
            server.Start();
            var accept = server.AcceptSocketAsync();
            var frameReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFrame = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var connection = await Connection.Create(server.LocalEndpoint, async _ =>
            {
                frameReceived.TrySetResult();
                await releaseFrame.Task;
            }, _ =>
            {
                closed.TrySetResult();
                return Task.CompletedTask;
            }, new SslOption(), null);
            using var peer = await accept;
            try
            {
                // a complete frame, then an incomplete one, so the reader keeps its buffer
                await peer.SendAsync(new byte[] { 0, 0, 0, 1, 42, 0, 0 });
                await frameReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // the events are raised on the thread that returns the buffer
                var before = ArrayPoolListener.ReturnsOnThisThread;
                connection.Close();
                Assert.Equal(before, ArrayPoolListener.ReturnsOnThisThread);
                Assert.True(connection.IsClosed);
            }
            finally
            {
                releaseFrame.TrySetResult();
            }

            await closed.Task.WaitAsync(TimeSpan.FromSeconds(10));
            connection.Dispose();
            Assert.True(pool.Returns > 0, "no ArrayPool events received, the test checks nothing");
        }

        /// <summary>
        /// The server can close the connection before the client starts the heartbeat.
        /// </summary>
        [Fact]
        public void HeartBeatShouldNotStartAfterClose()
        {
            var handler = new HeartBeatHandler(() => default, (_, _) => null, 60);
            handler.Close();
            handler.Start();
            Assert.False(handler.IsActive());
        }

        /// <summary>
        /// The user and the read loop can close the client at the same time, and both stop the heartbeat.
        /// It must not throw: the socket is closed after it. The test can miss the race, most likely on a single core.
        /// </summary>
        [Fact]
        public async Task ConcurrentCloseOfTheHeartBeatShouldNotThrow()
        {
            const int Workers = 8;
            const int HandlersPerWorker = 50_000;

            await Task.WhenAll(Enumerable.Range(0, Workers).Select(_ => Task.Run(() =>
            {
                var barrier = new Barrier(2);
                HeartBeatHandler handler = null;
                Exception error = null;

                void CloseAll(bool create)
                {
                    for (var i = 0; i < HandlersPerWorker; i++)
                    {
                        if (create)
                        {
                            handler = new HeartBeatHandler(() => default, (_, _) => null, 60);
                            handler.Start();
                        }

                        barrier.SignalAndWait();
                        // shift the two calls against each other, the critical moment is very short
                        for (var spin = create ? i % 100 : 50; spin > 0; spin--)
                        {
                            Volatile.Read(ref error);
                        }

                        try
                        {
                            handler.Close();
                        }
                        catch (Exception e)
                        {
                            Interlocked.CompareExchange(ref error, e, null);
                        }

                        barrier.SignalAndWait();
                    }
                }

                // a background thread, so a failure on one side does not keep the test process alive
                var other = new Thread(() => CloseAll(false)) { IsBackground = true };
                other.Start();
                CloseAll(true);
                Assert.True(other.Join(TimeSpan.FromSeconds(10)));
                Assert.Null(error);
            })));
        }

        /// <summary>
        /// The peer does not read, so a write is pending when two threads close the connection.
        /// Close() must not throw, must end the write and must close the socket.
        /// </summary>
        [Fact]
        public async Task ConcurrentCloseShouldEndAPendingWrite()
        {
            using var server = new TcpListener(IPAddress.Loopback, 0);
            server.Start();
            for (var i = 0; i < 20; i++)
            {
                var accept = server.AcceptSocketAsync();
                var connection = await Connection.Create(server.LocalEndpoint, _ => Task.CompletedTask,
                    _ => Task.CompletedTask, new SslOption(), null,
                    new RabbitMQ.Stream.Client.SocketOptions
                    {
                        SendBufferSize = 4096,
                        ReceiveBufferSize = 4096,
                        LingerOption = new LingerOption(true, 0)
                    });
                using var peer = await accept;

                // write until the socket buffers are full and one write does not complete
                Task write;
                do
                {
                    write = connection.Write(new CloseRequest(1, new string('x', 30000))).AsTask();
                } while (await Task.WhenAny(write, Task.Delay(200)) == write && write.IsCompletedSuccessfully);

                Assert.False(write.IsCompleted, "the write ended before the connection was closed");

                await Task.WhenAll(Task.Run(connection.Close), Task.Run(connection.Close));
                Assert.True(connection.IsClosed);

                await Assert.ThrowsAnyAsync<Exception>(() => write.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.True(write.IsFaulted || write.IsCanceled, "the pending write did not end");
                connection.Dispose();
            }
        }

        private sealed class ArrayPoolListener : EventListener
        {
            [ThreadStatic] private static bool s_busy;
            [ThreadStatic] private static int s_returnsOnThisThread;
            private readonly ConcurrentDictionary<(int, int), bool> _returned = new();
            private int _doubleReturns;
            private int _returns;

            public static int ReturnsOnThisThread => s_returnsOnThisThread;
            public int Returns => Volatile.Read(ref _returns);
            public int DoubleReturns => Volatile.Read(ref _doubleReturns);

            protected override void OnEventSourceCreated(EventSource eventSource)
            {
                if (eventSource.Name == "System.Buffers.ArrayPoolEventSource")
                {
                    EnableEvents(eventSource, EventLevel.Verbose);
                }
            }

            protected override void OnEventWritten(EventWrittenEventArgs eventData)
            {
                if (s_busy || eventData.EventName is not ("BufferRented" or "BufferReturned"))
                {
                    return;
                }

                s_busy = true;
                try
                {
                    var buffer = ((int)eventData.Payload[0], (int)eventData.Payload[1]);
                    var isReturn = eventData.EventName == "BufferReturned";
                    if (isReturn)
                    {
                        s_returnsOnThisThread++;
                        Interlocked.Increment(ref _returns);
                    }

                    if (isReturn && _returned.TryGetValue(buffer, out var returned) && returned)
                    {
                        Interlocked.Increment(ref _doubleReturns);
                    }

                    _returned[buffer] = isReturn;
                }
                finally
                {
                    s_busy = false;
                }
            }
        }
    }
}
