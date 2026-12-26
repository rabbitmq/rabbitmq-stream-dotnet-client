// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System.Collections.Generic;
using System.Text;
using RabbitMQ.Stream.Client;
using Xunit;

namespace Tests
{
    public class CompressionCodecTests
    {
        [Theory]
        [InlineData(System.IO.Compression.CompressionLevel.Fastest)]
        [InlineData(System.IO.Compression.CompressionLevel.NoCompression)]
        [InlineData(System.IO.Compression.CompressionLevel.Optimal)]
        [InlineData(System.IO.Compression.CompressionLevel.SmallestSize)]
        public void GzipCompressionCodec(System.IO.Compression.CompressionLevel compressionLevel)
        {
            var messages = new List<Message>();
            for (var i = 0; i < (ushort.MaxValue + 1); i++)
            {
                messages.Add(new Message(Encoding.UTF8.GetBytes($"data_{i}")));
            }

            var codec = new GzipCompressionCodec();
            codec.Compress(messages, compressionLevel);

            var compressed = new byte[codec.CompressedSize];
            var writeLength = codec.Write(compressed);
            Assert.Equal(writeLength, codec.CompressedSize);

            var unCompressed = codec.UnCompress(new System.Buffers.ReadOnlySequence<byte>(compressed), (uint)compressed.Length, (uint)codec.UnCompressedSize);
            Assert.Equal(unCompressed.Length, codec.UnCompressedSize);
        }

        [Theory]
        [InlineData(System.IO.Compression.CompressionLevel.Fastest)]
        [InlineData(System.IO.Compression.CompressionLevel.NoCompression)]
        [InlineData(System.IO.Compression.CompressionLevel.Optimal)]
        [InlineData(System.IO.Compression.CompressionLevel.SmallestSize)]
        public void NoneCompressionCodec(System.IO.Compression.CompressionLevel compressionLevel)
        {
            var messages = new List<Message>();
            for (var i = 0; i < (ushort.MaxValue + 1); i++)
            {
                messages.Add(new Message(Encoding.UTF8.GetBytes($"data_{i}")));
            }

            var codec = new NoneCompressionCodec();
            codec.Compress(messages, compressionLevel);
            Assert.Equal(codec.UnCompressedSize, codec.CompressedSize);

            var compressed = new byte[codec.CompressedSize];
            var writeLength = codec.Write(compressed);
            Assert.Equal(writeLength, codec.CompressedSize);

            var unCompressed = codec.UnCompress(new System.Buffers.ReadOnlySequence<byte>(compressed), (uint)compressed.Length, (uint)codec.UnCompressedSize);
            Assert.Equal(unCompressed.Length, codec.UnCompressedSize);
        }
    }
}
