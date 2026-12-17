# Pure Reactive Protocol Java

PRP provides a transport-neutral, duplex reactive session API for Java 21 and
later. The core uses Java `Flow` and `CompletionStage`; Reactor, Spring, RPC,
WebTransport and other integrations live in separate packages.

For opt-in [PRP/1 recovery](RESUME.md), connect with
`runtime.connect(new ResumableTransport(carrier))`. On a dedicated endpoint,
share a `ResumableTransport.Registry` across attachments. Call
`registry.accept(carrier, authenticatedScope)` and pass only a present
transport to `runtime.accept`. Close the registry at shutdown.
For server restarts and transfers, supply a shared `ResumeStore` and a
`StreamAcceptor` for restored streams as described in [recovery](RESUME.md).

`PrpRuntime.builder().closeTimeout(duration)` bounds the native CLOSE flush
(default one second). A pending heartbeat never queues additional probes.
`WebTransportServer.builder().dedicatedConnections(true)` retires an empty
HTTP/3 connection after a one-second grace period. Enable this only for a
dedicated WebTransport service with pooling disabled. The default preserves
the connection for reuse.

The shared [philosophy](https://github.com/joohyoungkim19940805/pure-reactive-protocol/blob/main/PHILOSOPHY.md),
[architecture](https://github.com/joohyoungkim19940805/pure-reactive-protocol/blob/main/ARCHITECTURE.md)
and [protocol](https://github.com/joohyoungkim19940805/pure-reactive-protocol/blob/main/PROTOCOL.md)
define the model. See [compact framing](COMPACT-FRAMING.md) for the opt-in wire
extension and [validation](VALIDATION.md) for tested behavior and limitations.

## Alpha5 WebTransport carrier

Declare just `com.byeolnaerim:pure-reactive-protocol:0.0.1-alpha5` when consuming
the resulting publication. This repository builds one classpath JAR. It contains
the modified Kwik 0.12.5 core under `tech.kwik.core`. Gradle and Maven metadata
supply its runtime dependencies and Flupke 0.9.4. Flupke's original transitive
Kwik is excluded. Avoid adding a second copy of the Kwik classes.

The vendored CID manager returns length zero for a peer that negotiated an empty
connection ID. Datagram limits and dispatch use Kwik's public methods directly.
Server packet processing and sending share 2 to 16 single-threaded event loops per
class loader. Each connection stays on one loop. The receive queue drops excess
UDP datagrams at 1,024 pending entries and the sender yields after 32 datagrams.
Handshake, close, idle and loss timers use separate shared queues. Serial callbacks
use a virtual thread only while draining work. The WebTransport stream prefix,
CONNECT capsule and application readers use one-shot readiness on vendored Kwik.
Blocking output and application callbacks can still use virtual threads.

The server advertises the HTTP/3 WebTransport settings for draft-17 and draft-16
alongside the legacy browser settings. Its QUIC connector accepts both v1 and v2,
including a switch to v2 during the handshake. Each connection supports one session.

The WebTransport adapter also handles unknown HTTP/3/GREASE frames according to
RFC 9114 and corrects Flupke 0.9.4's signed single-byte CONNECT capsule reads.
Known and forbidden frame types remain visible to the existing validator;
unknown payloads are skipped without allocating from their declared lengths.
These carrier corrections let the packaged library serve a standard browser
without application-local copies of its transport classes.

The results in [VALIDATION.md](VALIDATION.md) for older adapter builds are historical.
For the paired browser workload see the prp-lab durable capacity report.

## Build and release

Use JDK 21 or later. Run `bash gradlew build generatePomFileForMavenPublication
generateMetadataFileForMavenPublication` or the equivalent Gradle wrapper command
on Windows. The ordinary PRP artifact is in `build/libs`. The uncombined modified
Kwik binary and relinking sources are generated in `build/relink`. The
`kwikJar` task builds only the uncombined carrier. No second repository or
Maven publication is necessary. A push to master does not publish packages.
Never overwrite the released alpha4 artifact.

## License and replacing Kwik

Independent PRP code remains [Apache 2.0](LICENSE). The modified Kwik library
is **LGPL v3 or later**. See [the notice and instructions](third-party/kwik/NOTICE),
[LGPL v3](third-party/kwik/LGPL-3.txt) and [GPL v3](third-party/kwik/GPL-3.txt).
The PRP binary carries the uncombined library, licenses, corresponding source,
build files and replacement tool under `META-INF/kwik/`. Flupke and Agent15
retain their respective terms.

To use a different interface-compatible Kwik on the classpath, run
`python third-party/kwik/relink.py path/to/prp.jar out` and use
`out/prp-only.jar` with a replacement Kwik JAR and the original runtime
dependencies. To rebuild from source edit `third-party/kwik/src/main/java`
and run `bash gradlew jar`. Keep these materials available to recipients,
including when shipping PRP inside a larger distribution.
