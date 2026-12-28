// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using Xunit;

namespace Tests
{
    // These tests don't need a broker.
    // The client is connected to a local socket that is never read, so the socket buffers fill up
    // and a write blocks. This is what the client sees when the broker hangs.
    public class ClientBlockedWriteTests : IAsyncLifetime
    {
        private TcpListener _listener;
        private Socket _serverSide;
        private Client _client;
        private Task _blockedWrite;

        public async Task InitializeAsync()
        {
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            var accept = _listener.AcceptSocketAsync();
            _client = await Client.CreateWithoutHandshake(new ClientParameters
            {
                Endpoint = _listener.LocalEndpoint,
                RpcTimeOut = TimeSpan.FromMilliseconds(500)
            });
            _serverSide = await accept;

            // write until the socket buffers are full
            var message = new Message(new byte[1024 * 1024]);
            for (var i = 0; i < 1000; i++)
            {
                var write = _client.Publish(new Publish(1, new List<(ulong, Message)> { (1, message) })).AsTask();
                if (await Task.WhenAny(write, Task.Delay(TimeSpan.FromSeconds(1))) != write)
                {
                    _blockedWrite = write;
                    return;
                }

                await write;
            }

            Assert.Fail("No write blocked");
        }

        public Task DisposeAsync()
        {
            _blockedWrite?.IgnoreException();
            _serverSide?.Dispose();
            _listener?.Stop();
            return Task.CompletedTask;
        }

        private static async Task<ushort> ReadKey(NetworkStream stream)
        {
            var header = new byte[6];
            await stream.ReadExactlyAsync(header);
            var frameSize = BinaryPrimitives.ReadUInt32BigEndian(header);
            await stream.ReadExactlyAsync(new byte[frameSize - 2]);
            return BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(4));
        }

        // Reads what the client sent, up to the frame with the given key
        private async Task<List<ushort>> ReadKeysUntil(ushort lastKey)
        {
            await using var stream = new NetworkStream(_serverSide);
            var keys = new List<ushort>();
            do
            {
                keys.Add(await ReadKey(stream));
            } while (keys[^1] != lastKey);

            return keys;
        }

        // Fails instead of waiting forever. Not WaitAsync: its TimeoutException looks like the expected one.
        private static async Task ShouldThrow<T>(Task task) where T : Exception
        {
            Assert.Same(task, await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(15))));
            await Assert.ThrowsAnyAsync<T>(() => task);
        }

        // The server reads again. Returns the keys of the commands that waited for the blocked write.
        private async Task<List<ushort>> ReadCommandsAfterTheBlockedWrite()
        {
            var read = ReadKeysUntil(CreditRequest.Key);
            await _blockedWrite.WaitAsync(TimeSpan.FromSeconds(10));
            await _client.Credit(1, 1).AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            var keys = await read.WaitAsync(TimeSpan.FromSeconds(10));
            const ushort PublishKey = 2;
            return keys.Where(key => key != PublishKey && key != CreditRequest.Key).ToList();
        }

        [Fact]
        public async Task CommandsThatTimedOutBehindABlockedWriteShouldNotBeSentLater()
        {
            await ShouldThrow<OperationCanceledException>(_client.SendHeartBeat().AsTask());
            // The server reads again right after this timeout. The request must not be sent
            // even if the blocked write ends at the same moment.
            await ShouldThrow<TimeoutException>(_client.DeleteStream("stream").AsTask());

            Assert.Empty(await ReadCommandsAfterTheBlockedWrite());
        }

        [Fact]
        public async Task CommandsThatRemoveAnEntityShouldBeSentAfterTheTimeout()
        {
            await ShouldThrow<TimeoutException>(_client.DeletePublisher(1));
            await ShouldThrow<TimeoutException>(_client.Unsubscribe(1));

            Assert.Equal(new[] { DeletePublisherRequest.Key, UnsubscribeRequest.Key },
                await ReadCommandsAfterTheBlockedWrite());
        }

        [Fact]
        public async Task DeclarePublisherThatTimedOutShouldBeRemoved()
        {
            await ShouldThrow<TimeoutException>(_client.DeclarePublisher("", "stream", _ => { }, _ => { }));
            Assert.Empty(_client.Publishers);

            // the declare is not sent, but the client can't know if a declare reached the server
            Assert.Equal(new[] { DeletePublisherRequest.Key }, await ReadCommandsAfterTheBlockedWrite());
        }

        [Fact]
        public async Task AWriteThatHasStartedShouldNotBeCancelled()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var accept = listener.AcceptSocketAsync();
            var connection = await Connection.Create(listener.LocalEndpoint, _ => Task.CompletedTask,
                _ => Task.CompletedTask, new SslOption(), null);
            using var peer = await accept;
            using var cancelWait = new CancellationTokenSource();

            Task write = null;
            var written = 0;
            while (written < 10_000)
            {
                write = connection.Write(new CloseRequest(1, new string('x', 30000)), cancelWait.Token).AsTask();
                written++;
                if (await Task.WhenAny(write, Task.Delay(TimeSpan.FromSeconds(1))) != write)
                {
                    break;
                }

                await write;
            }

            cancelWait.Cancel();
            await Task.Delay(TimeSpan.FromMilliseconds(200));
            Assert.False(write.IsCompleted);

            // the server reads again and gets all the frames completely
            await using var stream = new NetworkStream(peer);
            for (var i = 0; i < written; i++)
            {
                Assert.Equal(CloseRequest.Key, await ReadKey(stream).WaitAsync(TimeSpan.FromSeconds(10)));
            }

            await write.WaitAsync(TimeSpan.FromSeconds(10));
            connection.Close();
            connection.Dispose();
        }

        [Fact]
        public async Task RequestShouldTimeOutWhenAWriteIsBlocked()
        {
            var request = _client.Request<MetaDataQuery, MetaDataResponse>(
                corr => new MetaDataQuery(corr, new[] { "stream" }), TimeSpan.FromMilliseconds(500)).AsTask();

            Assert.Same(request, await Task.WhenAny(request, Task.Delay(TimeSpan.FromSeconds(10))));
            await Assert.ThrowsAsync<TimeoutException>(() => request);

            // The write in progress must go on. Stopping it in the middle of a frame breaks the connection.
            Assert.False(_blockedWrite.IsCompleted);
            Assert.False(_client.IsClosed);
        }

        [Fact]
        public async Task CloseShouldCloseTheSocketWhenAWriteIsBlocked()
        {
            var closedReason = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            _client.ConnectionClosed += reason =>
            {
                closedReason.TrySetResult(reason);
                return Task.CompletedTask;
            };

            var close = _client.Close("test");

            // Close waits up to 10 seconds for the response of the server
            Assert.Same(close, await Task.WhenAny(close, Task.Delay(TimeSpan.FromSeconds(20))));
            await close;
            Assert.True(_client.IsClosed);
            Assert.Equal(ConnectionClosedReason.Normal, await closedReason.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            await Assert.ThrowsAnyAsync<Exception>(() => _blockedWrite.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(_blockedWrite.IsCompleted);
        }
    }
}
