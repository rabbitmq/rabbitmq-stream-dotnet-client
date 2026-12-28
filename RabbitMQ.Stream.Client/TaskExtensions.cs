// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System.Threading;
using System.Threading.Tasks;

namespace RabbitMQ.Stream.Client;

internal static class TaskExtensions
{
    // For a task that nobody awaits anymore. If it fails later,
    // the exception must not raise TaskScheduler.UnobservedTaskException.
    internal static void IgnoreException(this Task task)
    {
        _ = task.ContinueWith(static t => _ = t.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }
}
