// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Threading;

namespace RabbitMQ.Stream.Client
{
    public class SslException : Exception
    {
        public SslException(string message) : base(message)
        {
        }
    }

    /// <summary>
    /// Represents an <see cref="SslHelper"/> which does the actual heavy lifting to set up an SSL connection,
    ///  using the config options in an <see cref="SslOption"/> to make things cleaner.
    /// </summary>
    internal class SslHelper
    {
        private readonly SslOption _sslOption;

        private SslHelper(SslOption sslOption)
        {
            _sslOption = sslOption;
        }

        /// <summary>
        /// Upgrade a Tcp stream to an Ssl stream using the TLS options provided.
        /// </summary>
        public static System.IO.Stream TcpUpgrade(System.IO.Stream tcpStream, SslOption options)
        {
            // The callbacks are passed through SslClientAuthenticationOptions and not through the
            // SslStream constructor: SslStream does not allow the same callback to be set in both places.
            // Setting them here lets SslOption.ConfigureSslClientAuthenticationOptions override them.
            var sslStream = new SslStream(tcpStream, false);
            try
            {
                var TryAuthenticating = (SslOption opts) =>
                {
                    sslStream
                        .AuthenticateAsClientAsync(CreateSslClientAuthenticationOptions(opts),
                            CancellationToken.None)
                        .GetAwaiter().GetResult();
                };
                try
                {
                    TryAuthenticating(options);
                }
                catch (ArgumentException e) when (e.ParamName == "sslProtocolType" &&
                                                  options.Version == SslProtocols.None)
                {
                    // SslProtocols.None is dysfunctional in this environment, possibly due to TLS version restrictions
                    // in the app context, system or .NET version-specific behavior. See rabbitmq/rabbitmq-dotnet-client#764
                    // for background.
                    options.UseFallbackTlsVersions();
                    TryAuthenticating(options);
                }
            }
            catch (Exception exception)
            {
                throw new SslException($"unable to establish SSL connection. {exception.Message}");
            }

            return sslStream;
        }

        /// <summary>
        /// Builds the <see cref="SslClientAuthenticationOptions"/> used for the handshake from an <see cref="SslOption"/>.
        /// <see cref="SslOption.ConfigureSslClientAuthenticationOptions"/> is applied last, so the user callback
        /// can override every value computed here.
        /// </summary>
        internal static SslClientAuthenticationOptions CreateSslClientAuthenticationOptions(SslOption options)
        {
            var helper = new SslHelper(options);
            var sslClientAuthenticationOptions = new SslClientAuthenticationOptions
            {
                TargetHost = options.ServerName,
                ClientCertificates = options.Certs,
                EnabledSslProtocols = options.Version,
                CertificateRevocationCheckMode = options.CheckCertificateRevocation
                    ? X509RevocationMode.Online
                    : X509RevocationMode.NoCheck,
                RemoteCertificateValidationCallback =
                    options.CertificateValidationCallback ?? helper.CertificateValidationCallback,
                LocalCertificateSelectionCallback =
                    options.CertificateSelectionCallback ?? helper.CertificateSelectionCallback,
                // when null the platform default chain policy is used, as before
                CertificateChainPolicy = options.CertificateChainPolicy,
            };

            options.ConfigureSslClientAuthenticationOptions?.Invoke(sslClientAuthenticationOptions);
            return sslClientAuthenticationOptions;
        }

        private X509Certificate CertificateSelectionCallback(object sender, string targetHost,
            X509CertificateCollection localCertificates, X509Certificate remoteCertificate, string[] acceptableIssuers)
        {
            if (acceptableIssuers != null && acceptableIssuers.Length > 0 &&
                localCertificates != null && localCertificates.Count > 0)
            {
                foreach (var certificate in localCertificates)
                {
                    if (Array.IndexOf(acceptableIssuers, certificate.Issuer) != -1)
                    {
                        return certificate;
                    }
                }
            }

            if (localCertificates != null && localCertificates.Count > 0)
            {
                return localCertificates[0];
            }

            return null;
        }

        private bool CertificateValidationCallback(object sender, X509Certificate certificate,
            X509Chain chain, SslPolicyErrors sslPolicyErrors)
        {
            return (sslPolicyErrors & ~_sslOption.AcceptablePolicyErrors) == SslPolicyErrors.None;
        }
    }
}
