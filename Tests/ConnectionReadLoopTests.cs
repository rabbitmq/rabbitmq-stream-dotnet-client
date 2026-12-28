// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using Xunit;

namespace Tests
{
    public class ConnectionReadLoopTests
    {
        /// <summary>
        /// The peer closes its side of the connection in the middle of a frame.
        /// The complete frames must be handled, then the read loop must end and raise the closed callback.
        /// Without the callback the reliable producer and consumer do not reconnect. No broker needed.
        /// </summary>
        [Fact]
        public async Task ReadLoopShouldEndWhenThePeerClosesInsideAFrame()
        {
            using var server = new TcpListener(IPAddress.Loopback, 0);
            server.Start();
            var accept = server.AcceptSocketAsync();
            var frames = 0;
            var closed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var connection = await Connection.Create(server.LocalEndpoint, _ =>
            {
                Interlocked.Increment(ref frames);
                return Task.CompletedTask;
            }, reason =>
            {
                closed.TrySetResult(reason);
                return Task.CompletedTask;
            }, new SslOption(), null);
            using var peer = await accept;
            try
            {
                // two complete frames, then an incomplete one
                await peer.SendAsync(new byte[] { 0, 0, 0, 1, 42, 0, 0, 0, 1, 43, 0, 0 });
                peer.Shutdown(SocketShutdown.Send);

                Assert.Equal(ConnectionClosedReason.Unexpected, await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal(2, frames);
            }
            finally
            {
                connection.Close();
                connection.Dispose();
            }
        }
    }
}
