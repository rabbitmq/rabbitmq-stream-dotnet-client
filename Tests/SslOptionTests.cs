// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using Xunit;

namespace Tests
{
    /// <summary>
    /// Tests for the TLS client configuration exposed by <see cref="SslOption"/>.
    /// These tests do not need a broker: the TLS peer is a local loopback listener.
    /// </summary>
    public class SslOptionTests
    {
        [Fact]
        public void SslOptionIsMappedToSslClientAuthenticationOptions()
        {
            var sslOption = new SslOption("my-server-name")
            {
                Enabled = true,
                Version = SslProtocols.Tls12,
                CheckCertificateRevocation = true,
            };

            var authOptions = SslHelper.CreateSslClientAuthenticationOptions(sslOption);

            Assert.Equal("my-server-name", authOptions.TargetHost);
            Assert.Equal(SslProtocols.Tls12, authOptions.EnabledSslProtocols);
            Assert.Equal(X509RevocationMode.Online, authOptions.CertificateRevocationCheckMode);
            // not set by default: the platform default chain policy is used, as before
            Assert.Null(authOptions.CertificateChainPolicy);
            // the client always has a validation and a selection callback, user provided or built-in
            Assert.NotNull(authOptions.RemoteCertificateValidationCallback);
            Assert.NotNull(authOptions.LocalCertificateSelectionCallback);
        }

        [Fact]
        public void NoCheckRevocationIsTheDefault()
        {
            var authOptions = SslHelper.CreateSslClientAuthenticationOptions(new SslOption());
            Assert.Equal(X509RevocationMode.NoCheck, authOptions.CertificateRevocationCheckMode);
        }

        [Fact]
        public void CertificateChainPolicyIsPassedToTheClientAuthenticationOptions()
        {
            var chainPolicy = new X509ChainPolicy { DisableCertificateDownloads = true };
            var sslOption = new SslOption { Enabled = true, CertificateChainPolicy = chainPolicy };

            var authOptions = SslHelper.CreateSslClientAuthenticationOptions(sslOption);

            Assert.Same(chainPolicy, authOptions.CertificateChainPolicy);
        }

        [Fact]
        public void ConfigureSslClientAuthenticationOptionsCanOverrideEveryValue()
        {
            var chainPolicy = new X509ChainPolicy { DisableCertificateDownloads = true };
            var sslOption = new SslOption("my-server-name")
            {
                Enabled = true,
                Version = SslProtocols.Tls12,
                ConfigureSslClientAuthenticationOptions = options =>
                {
                    options.TargetHost = "another-server-name";
                    options.EnabledSslProtocols = SslProtocols.Tls13;
                    options.CertificateChainPolicy = chainPolicy;
                }
            };

            var authOptions = SslHelper.CreateSslClientAuthenticationOptions(sslOption);

            Assert.Equal("another-server-name", authOptions.TargetHost);
            Assert.Equal(SslProtocols.Tls13, authOptions.EnabledSslProtocols);
            Assert.Same(chainPolicy, authOptions.CertificateChainPolicy);
        }

        /// <summary>
        /// The chain is built by the TLS stack before the validation callback is invoked.
        /// This test checks that the user supplied chain policy is the one the TLS stack uses,
        /// so settings like DisableCertificateDownloads are honoured for the peer's certificate.
        /// See https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/issues/484
        /// </summary>
        [Fact]
        public async Task TheChainPolicyIsUsedToValidateTheServerCertificate()
        {
            using var serverCertificate = CreateSelfSignedCertificate();
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var serverTask = AcceptOneTlsConnection(listener, serverCertificate);

            var chainPolicy = new X509ChainPolicy
            {
                DisableCertificateDownloads = true,
                RevocationMode = X509RevocationMode.NoCheck,
                VerificationFlags = X509VerificationFlags.AllowUnknownCertificateAuthority,
            };

            X509ChainPolicy policyUsedByTheTlsStack = null;
            var validationCallbackInvoked = false;
            // note: the TLS stack clones the policy for each handshake, so the instance received by the
            // callback is not the same object; the values are what matters here.
            var sslOption = new SslOption("localhost")
            {
                Enabled = true,
                CertificateChainPolicy = chainPolicy,
                CertificateValidationCallback = (_, _, chain, _) =>
                {
                    validationCallbackInvoked = true;
                    policyUsedByTheTlsStack = chain?.ChainPolicy;
                    // the certificate is self signed, accept it anyway
                    return true;
                }
            };

            try
            {
                using var tcpClient = new TcpClient();
                await tcpClient.ConnectAsync(IPAddress.Loopback, port);
                await using var sslStream = SslHelper.TcpUpgrade(tcpClient.GetStream(), sslOption);

                Assert.True(validationCallbackInvoked);
                Assert.NotNull(policyUsedByTheTlsStack);
                Assert.True(policyUsedByTheTlsStack.DisableCertificateDownloads);
                Assert.Equal(X509VerificationFlags.AllowUnknownCertificateAuthority,
                    policyUsedByTheTlsStack.VerificationFlags);
            }
            finally
            {
                listener.Stop();
                await serverTask;
            }
        }

        /// <summary>
        /// Without a chain policy the client keeps working as before.
        /// </summary>
        [Fact]
        public async Task TheHandshakeWorksWithoutAChainPolicy()
        {
            using var serverCertificate = CreateSelfSignedCertificate();
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var serverTask = AcceptOneTlsConnection(listener, serverCertificate);

            var configureInvoked = false;
            var sslOption = new SslOption("localhost")
            {
                Enabled = true,
                AcceptablePolicyErrors = SslPolicyErrors.RemoteCertificateChainErrors |
                                         SslPolicyErrors.RemoteCertificateNameMismatch,
                ConfigureSslClientAuthenticationOptions = _ => configureInvoked = true
            };

            try
            {
                using var tcpClient = new TcpClient();
                await tcpClient.ConnectAsync(IPAddress.Loopback, port);
                await using var sslStream = SslHelper.TcpUpgrade(tcpClient.GetStream(), sslOption);

                Assert.True(configureInvoked);
                Assert.True(((SslStream)sslStream).IsAuthenticated);
            }
            finally
            {
                listener.Stop();
                await serverTask;
            }
        }

        private static Task AcceptOneTlsConnection(TcpListener listener, X509Certificate2 certificate)
        {
            return Task.Run(async () =>
            {
                try
                {
                    using var client = await listener.AcceptTcpClientAsync();
                    await using var sslStream = new SslStream(client.GetStream(), false);
                    await sslStream.AuthenticateAsServerAsync(certificate, false, false);
                }
                catch (Exception)
                {
                    // the client may close the connection as soon as the handshake is done
                }
            });
        }

        private static X509Certificate2 CreateSelfSignedCertificate()
        {
            using var rsa = RSA.Create(2048);
            var request = new CertificateRequest("CN=localhost", rsa, HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);
            var subjectAlternativeName = new SubjectAlternativeNameBuilder();
            subjectAlternativeName.AddDnsName("localhost");
            request.CertificateExtensions.Add(subjectAlternativeName.Build());
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
            request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
                new OidCollection { new Oid("1.3.6.1.5.5.7.3.1") /* server authentication */ }, false));

            using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1),
                DateTimeOffset.UtcNow.AddDays(1));
            // export/import so the private key is usable by SslStream on every platform
            return new X509Certificate2(certificate.Export(X509ContentType.Pfx));
        }
    }
}
