<p align="center">
  <img src="https://raw.githubusercontent.com/JorgeCostaMacia/bus-rabbitmq-dotnet/main/assets/social-preview.png" width="100%" alt="bus-rabbitmq-dotnet" />
</p>

# bus-rabbitmq-dotnet

> The RabbitMQ transport of [JorgeCostaMacia.Bus](https://github.com/JorgeCostaMacia/bus-dotnet) — the command/event bus over the official RabbitMQ.Client (v7, async), with Quartz-backed delayed retry and health checks — each scoped to a single concern and released together, under one version, as `JorgeCostaMacia.Bus.RabbitMQ.*`.

[![License](https://img.shields.io/github/license/JorgeCostaMacia/bus-rabbitmq-dotnet.svg)](LICENSE.txt)
[![Release](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/actions/workflows/release.yml)

A MassTransit-free bus: the contracts live in [bus-dotnet](https://github.com/JorgeCostaMacia/bus-dotnet), the other transport in [bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet), and each releases on its own. Part of the `JorgeCostaMacia.*` family, alongside [ddd-dotnet](https://github.com/JorgeCostaMacia/ddd-dotnet) (DDD building blocks), [quartz-dotnet](https://github.com/JorgeCostaMacia/quartz-dotnet) (Quartz.NET extensions), [serilog-dotnet](https://github.com/JorgeCostaMacia/serilog-dotnet) (the Serilog baseline) and [http-dotnet](https://github.com/JorgeCostaMacia/http-dotnet) (ASP.NET Core).

## Requirements

A project on **.NET 10** or **.NET 11**. To build this repository, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Packages

| Package | What it does |
| --- | --- |
| [JorgeCostaMacia.Bus.RabbitMQ](https://www.nuget.org/packages/JorgeCostaMacia.Bus.RabbitMQ/) | Transport on the official `RabbitMQ.Client` — commands (`Send`) and events (`Publish`). |
| [JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz](https://www.nuget.org/packages/JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz/) | Quartz-backed delayed retry for the transport — parks a failed delivery and re-produces it at its time. |
| [JorgeCostaMacia.Bus.RabbitMQ.HealthChecks](https://www.nuget.org/packages/JorgeCostaMacia.Bus.RabbitMQ.HealthChecks/) | Health check for the transport — the shared connection's state on ASP.NET Core health endpoints. |

## Upgrading

What each version asks of you, when it asks anything, and what it changes are in [CHANGELOG.md](CHANGELOG.md). Every run on `main` that makes no release also publishes a prerelease, `X.Y.Z-dev.<run>`, to try a change before its release; depend only on the stable versions. The runs go one at a time: after quick merges, only the last one publishes, and its prerelease has the changes of the ones before.

## Contact

- [LinkedIn](https://www.linkedin.com/in/jorge-costa-macia-842817164/)
- [GitHub](https://github.com/JorgeCostaMacia/)
- [Bitbucket](https://bitbucket.org/jorgecostamacia/)
