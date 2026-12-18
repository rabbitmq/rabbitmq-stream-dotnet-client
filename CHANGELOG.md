# Changelog

All notable changes to this project will be documented in this file.

## [1.14.0]
### 1.14.0 - 2026-14-12
- [Release notes 1.14.0](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.14.0)
### Enhancements
- Add stream-initial-offset support to StreamSpec by @Gsantomaggio in [#497](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/497)
- fix: honor endpoint address family in DNS resolver by @pcbeingused33 in [#499](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/499)
- The double pass through the collection by @SoftStoneDevelop in [#492](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/492)
- Change NuGet Trusted publisher owner to RabbitMQ by @Gsantomaggio in [#501](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/501)
- Actualize the 'Shipped' file according to the data from the latest release by @SoftStoneDevelop in [#508](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/508)
- Preserve broker errors when querying super stream publishing IDs by @pcbeingused33 in [#502](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/502)
- Don't cache the routes of a failed super stream route query by @pcbeingused33 in [#512](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/512)

### Bug Fix
- fix: honor endpoint address family when resolving broker DNS by @pcbeingused33 in [#495](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/495)
- fix: pass InitialCredits to super stream partition consumers by @pcbeingused33 in [#500](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/500)
- Fix CI setup script for bash 3.2 compatibility by @Gsantomaggio in [#509](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/509)

## [1.13.0]
### 1.13.0 - 2026-16-11
- [Release notes 1.13.0](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.13.0)
### Breaking Changes
- Change the offset restart during the reconnection by @Gsantomaggio in [#493](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/493)

### Enhancements
- Bump GitHub Actions to Node 24 compatible versions by @Gsantomaggio in [#483](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/483)
- Using PipeWriter.GetMemory instead of allocate new array by @SoftStoneDevelop in [#488](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/488)
- Add SubscriptionListener to ConsumerConfig by @Gsantomaggio in [#491](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/491)
- Fix consumer credit leak on skipped chunks and always notify metadata handler by @Gsantomaggio in [#494](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/494)
- Update nuget deploy to Trusted Publishing by @Gsantomaggio in [#496](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/496)
- Excessive blocking in calls has been removed by @SoftStoneDevelop in [#486](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/486)

### Bug Fix
- Fix the number of open/closed connections being calculated incorrectly by @SoftStoneDevelop in [#487](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/487)

## [1.12.2]
### 1.12.2 - 2026-19-10
- [Release notes 1.12.2](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.12.2)
### Enhancements
- Add docker test image by @Gsantomaggio in [#477](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/477)
- Fix connection pool races during reconnection by @Gsantomaggio in [#481](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/481)
- Consumer improvements by @Gsantomaggio in [#482](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/482)

### Bug Fix
- Fix connection value task by @Gsantomaggio in [#478](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/478)
- Avoid zombie consumers when requests time out by @Gsantomaggio in [#480](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/480)

## [1.12.1]
### 1.12.1 - 2026-09-09
- [Release notes 1.12.1](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.12.1)
### Enhancements
- Split aggregated publish batches on MaxFrameSize by @KristianS93 in [#473](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/473)
- Replace azure lite client with rabbitmq amqp1.0 client by @Gsantomaggio in [#474](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/474)

### Bug Fix
- Fix message buffer size by @Gsantomaggio in [#471](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/471)

## [1.12.0]
### 1.12.0 - 2026-15-06
- [Release notes 1.12.0](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.12.0)
### Enhancements
- Implement `DnsAddressResolver` and `ResolveAsync` for DNS Load Balanced clusters by @lukas8219 in [#466](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/466)

### Documentation
- Add documentation about `DnsAddressResolver` by @lukas8219 in [#467](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/467)
- Update documentation for DNS address resolver by @Gsantomaggio in [#468](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/468)

## [1.11.2]
### 1.11.2 - 2026-18-05
- [Release notes 1.11.2](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.11.2)
### Enhancements
- Expose server ServerProperties by @Gsantomaggio in [#465](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/465)

## [1.11.0]
### 1.11.0 - 2026-17-03
- [Release notes 1.11.0](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.11.0)

### Enhancements
- Improve connection pool by @Gsantomaggio in [#449](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/449)
- feat: implement IAsyncDisposable on StreamSystem by @Gsantomaggio in [#457](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/457)
- The ConfirmationPipe improvement by @Gsantomaggio in [#458](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/458)
- Add StatusChanged docs, locator reconnection retries by @Gsantomaggio in [#459](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/459)
- Improve client documentation by @Gsantomaggio in [#460](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/460)
- Add client documentation by @Gsantomaggio in [#461](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/461)

### Bug Fix
- fix stream filter example dependencies updated by @Gsantomaggio in [#452](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/452)

## [1.10.0]
### 1.10.0 - 2026-14-01
- [Release notes 1.10.0](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.10.0)

### Added
- Metrics to stream client by @Zerpet in [#443](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/443)

### Fixed
- Fix Flow Control for super stream by @Gsantomaggio in [#445](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/445)

## [1.9.3]

### 1.9.3 - 2025-18-11
- [Release notes 1.9.3](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/releases/tag/v1.9.3)

### Change
- Improves shutdown and cleanup logic for producers and consumers by @Gsantomaggio in [#440](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/pull/440)
