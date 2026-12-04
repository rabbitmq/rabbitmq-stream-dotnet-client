// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Collections.Generic;

namespace RabbitMQ.Stream.Client
{
    public readonly struct Publish : ICommand
    {
        private const ushort Key = 2;
        private static byte Version => Consts.Version1;
        internal const int HeaderSize = 9;
        internal const int MessageHeaderSize = 8 + 4; // publishingId + message size

        public int SizeNeeded
        {
            get
            {
                var size = Publish.HeaderSize; // pre amble 
                foreach (var (_, msg) in messages)
                {
                    size += Publish.MessageHeaderSize + msg.Size;
                }

                return size;
            }
        }

        internal readonly byte publisherId;
        private readonly List<(ulong, IMessage)> messages;
        public int MessageCount { get; }

        public Publish(byte publisherId, List<(ulong, IMessage)> messages)
        {
            this.publisherId = publisherId;
            this.messages = messages;
            MessageCount = messages.Count;
        }

        public int Write(Span<byte> span)
        {
            var offset = WireFormatting.WriteUInt16(span, Key);
            offset += WireFormatting.WriteUInt16(span[offset..], Version);
            offset += WireFormatting.WriteByte(span[offset..], publisherId);
            // this assumes we never write an empty publish frame
            offset += WireFormatting.WriteInt32(span[offset..], MessageCount);
            foreach (var (publishingId, msg) in messages)
            {
                offset += WireFormatting.WriteUInt64(span[offset..], publishingId);
                // this only write "simple" messages, we assume msg is just the binary body
                // not stream encoded data
                offset += WireFormatting.WriteUInt32(span[offset..], (uint)msg.Size);
                offset += msg.Write(span[offset..]);

                msg.Release();
            }

            return offset;
        }
    }
}
