package toolycity.gtfs

/** Official GTFS-Realtime proto2 schema pin. The packaged Java bindings are
  * used because stable sbt-protoc does not publish an sbt 2 plugin artifact.
  */
object GtfsSchema:
  val UpstreamRepository = "google/transit"
  val UpstreamRevision = "68158bdce33d8c9c79d07e3a02972aa32d735e5c"
  val UpstreamPath = "gtfs-realtime/proto/gtfs-realtime.proto"
