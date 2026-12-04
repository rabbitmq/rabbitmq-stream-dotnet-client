// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using RabbitMQ.Stream.Client.AMQP;

namespace RabbitMQ.Stream.Client
{
    public interface IMessage
    {
        Annotations Annotations { get; }

        ApplicationProperties ApplicationProperties { get; set; }

        Properties Properties { get; set; }

        Data Data { get; }

        // MessageHeader and AmqpValue are only in get.
        // Just to have the compatibility with AMQP 1.0
        // In this specific case it is not needed
        Header MessageHeader { get; }

        object AmqpValue { get; }

        internal ulong MessageOffset { get; set; }

        int Size { get; }

        int Write(Span<byte> span);

        /// <summary>
        /// Release the resources after send message
        /// </summary>
        void Release();
    }

    public class Message : BaseMessage
    {
        public Message(byte[] data) : base(new Data(new ReadOnlySequence<byte>(data)))
        {
        }

        public Message(Data data) : base(data)
        {
        }

        public override void Release()
        {
            // We’re not doing anything, because in this implementation our memory isn’t from the pool.
        }
    }

    public class MessageMemory : BaseMessage
    {
        private IMemoryOwner<byte> memory;

        public MessageMemory(IMemoryOwner<byte> memory, int size) : base(new Data(new ReadOnlySequence<byte>(memory.Memory.Slice(0, size))))
        {
            this.memory = memory;
        }

        public MessageMemory(Data data) : base(data)
        {
        }

        public override void Release()
        {
            if (memory != null)
            {
                memory.Dispose();
                memory = null;
            }
        }
    }

    public abstract class BaseMessage : IMessage
    {
        protected BaseMessage(Data data)
        {
            Data = data;
        }

        public Annotations Annotations { get; internal set; }

        public ApplicationProperties ApplicationProperties { get; set; }

        public Properties Properties { get; set; }

        public Data Data { get; }

        public Header MessageHeader { get; internal set; }

        public object AmqpValue { get; internal set; }

        ulong IMessage.MessageOffset { get; set; }

        public int Size => Data.Size +
                           (Properties?.Size ?? 0) +
                           (Annotations?.Size ?? 0) +
                           (ApplicationProperties?.Size ?? 0);

        public int Write(Span<byte> span)
        {
            var offset = 0;
            if (Properties != null)
            {
                offset += Properties.Write(span[offset..]);
            }

            if (ApplicationProperties != null)
            {
                offset += ApplicationProperties.Write(span[offset..]);
            }

            if (Annotations != null)
            {
                offset += Annotations.Write(span[offset..]);
            }

            offset += Data.Write(span[offset..]);
            return offset;
        }

        public ReadOnlySequence<byte> Serialize()
        {
            //what a massive cludge
            var data = new byte[Data.Size];
            Data.Write(data);
            return new ReadOnlySequence<byte>(data);
        }

        public abstract void Release();

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        // This wrapper was added to be used in async methods
        // where the SequenceReader is not available
        // see RawConsumer:ParseChunk for more details
        // at some point we could remove this wrapper
        // and use system.io.pipeline instead of SequenceReader
        public static IMessage From(ref ReadOnlySequence<byte> seq, uint len)
        {
            var reader = new SequenceReader<byte>(seq);
            return From(ref reader, len);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static IMessage From(ref SequenceReader<byte> reader, uint len)
        {
            //                                                         Bare Message
            //                                                             |
            //                                       .---------------------+--------------------.
            //                                      |                                           |
            // +--------+-------------+-------------+------------+--------------+--------------+--------
            // | header | delivery-   | message-    | properties | application- | application- | footer |
            // |        | annotations | annotations |             | properties  | data         |        |
            // +--------+-------------+-------------+------------+--------------+--------------+--------+ 
            // Altogether a message consists of the following sections:
            // • Zero or one header.
            // • Zero or one delivery-annotations.
            // • Zero or one message-annotations.
            // • Zero or one properties.
            // • Zero or one application-properties.
            // • The body consists of either: one or more data sections, one or more amqp-sequence sections,
            // or a single amqp-value section.
            // • Zero or one footer.

            //parse AMQP encoded data
            var offset = 0;
            Annotations annotations = null;
            Header header = null;
            Data data = default;
            Properties properties = null;
            object amqpValue = null;
            ApplicationProperties applicationProperties = null;
            while (offset != len)
            {
                var dataCode = DescribedFormatCode.Read(ref reader);
                switch (dataCode)
                {
                    case DescribedFormatCode.ApplicationData:
                        offset += DescribedFormatCode.Size;
                        data = Data.Parse(ref reader, ref offset);
                        break;
                    case DescribedFormatCode.MessageAnnotations:
                        offset += DescribedFormatCode.Size;
                        annotations = Annotations.Parse<Annotations>(ref reader, ref offset);
                        break;
                    case DescribedFormatCode.MessageProperties:
                        reader.Rewind(DescribedFormatCode.Size);
                        properties = Properties.Parse(ref reader, ref offset);
                        break;
                    case DescribedFormatCode.ApplicationProperties:
                        offset += DescribedFormatCode.Size;
                        applicationProperties =
                            ApplicationProperties.Parse<ApplicationProperties>(ref reader, ref offset);
                        break;
                    case DescribedFormatCode.MessageHeader:
                        reader.Rewind(DescribedFormatCode.Size);
                        header = Header.Parse(ref reader, ref offset);
                        break;
                    case DescribedFormatCode.AmqpValue:
                        offset += DescribedFormatCode.Size;
                        offset += AmqpWireFormatting.ReadAny(ref reader, out amqpValue);
                        break;
                    default:
                        throw new ArgumentOutOfRangeException($"dataCode: {dataCode} not handled");
                }
            }

            var msg = new Message(data)
            {
                Annotations = annotations,
                Properties = properties,
                ApplicationProperties = applicationProperties,
                AmqpValue = amqpValue,
                MessageHeader = header
            };

            return msg;
        }
    }
}
