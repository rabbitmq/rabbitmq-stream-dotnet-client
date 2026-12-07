// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO.Compression;
using System.Reflection;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using Xunit;

namespace Tests;

public class SuperStreamPublishingIdTests
{
    [Fact]
    public async Task PropagatesPartitionProtocolException()
    {
        var error = new GenericProtocolException(ResponseCode.StreamDoesNotExist, "super-1");
        var producer = CreateProducer(Task.FromResult(12UL), Task.FromException<ulong>(error));

        var thrown = await Assert.ThrowsAsync<GenericProtocolException>(producer.GetLastPublishingId);
        Assert.Same(error, thrown);
    }

    [Fact]
    public async Task ReturnsLowestPartitionPublishingId()
    {
        var producer = CreateProducer(Task.FromResult(12UL), Task.FromResult(3UL), Task.FromResult(8UL));

        Assert.Equal(3UL, await producer.GetLastPublishingId());
    }

    private static ISuperStreamProducer CreateProducer(params Task<ulong>[] publishingIds)
    {
        var partitions = new Dictionary<string, StreamInfo>();
        for (var i = 0; i < publishingIds.Length; i++)
        {
            partitions.Add($"super-{i}", default);
        }

        var producer = RawSuperStreamProducer.Create(new RawSuperStreamProducerConfig("super"),
            partitions, new ClientParameters());

        // Seed the partition producers so the test can exercise the query without a broker.
        var producers = (ConcurrentDictionary<string, IProducer>)typeof(RawSuperStreamProducer)
            .GetField("_producers", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(producer)!;
        for (var i = 0; i < publishingIds.Length; i++)
        {
            producers[$"super-{i}"] = new PartitionProducer(publishingIds[i]);
        }

        return producer;
    }

    private sealed class PartitionProducer(Task<ulong> publishingId) : IProducer
    {
        public Task<ulong> GetLastPublishingId() => publishingId;

        public ValueTask Send(ulong id, Message message) => throw new NotSupportedException();
        public ValueTask Send(List<(ulong, Message)> messages) => throw new NotSupportedException();
        public ValueTask Send(ulong id, List<Message> messages, CompressionType compressionType, CompressionLevel compressionLevel) =>
            throw new NotSupportedException();

        public Task<ResponseCode> Close() => throw new NotSupportedException();
        public bool IsOpen() => throw new NotSupportedException();
        public void Dispose() { }
        public int MessagesSent => throw new NotSupportedException();
        public int ConfirmFrames => throw new NotSupportedException();
        public int IncomingFrames => throw new NotSupportedException();
        public int PublishCommandsSent => throw new NotSupportedException();
        public int PendingCount => throw new NotSupportedException();
        public ProducerInfo Info => throw new NotSupportedException();
    }
}
