// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System.Collections.Generic;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using Xunit;

namespace Tests;

public class KeyRoutingStrategyTests
{
    [Fact]
    public async Task QueriesTheRouteAgainAfterAFailedQuery()
    {
        var responses = new Queue<RouteQueryResponse>(new[]
        {
            new RouteQueryResponse(1, ResponseCode.StreamNotAvailable, new List<string>()),
            new RouteQueryResponse(2, ResponseCode.Ok, new List<string> { "invoices-italy" })
        });
        var strategy = new KeyRoutingStrategy(_ => "italy",
            (_, _) => Task.FromResult(responses.Dequeue()), "invoices");
        var message = new Message(new byte[] { 1 });
        var partitions = new List<string> { "invoices-italy" };

        var ex = await Assert.ThrowsAsync<QueryException>(async () =>
            await strategy.Route(message, partitions));
        Assert.Contains(ResponseCode.StreamNotAvailable.ToString(), ex.Message);
        Assert.Equal(partitions, await strategy.Route(message, partitions));
        // the successful answer is cached: a third query would find the queue empty
        Assert.Equal(partitions, await strategy.Route(message, partitions));
    }
}
