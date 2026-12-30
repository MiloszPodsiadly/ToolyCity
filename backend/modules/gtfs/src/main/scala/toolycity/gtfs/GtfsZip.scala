package toolycity.gtfs

import cats.effect.{Async, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.zip.{CRC32, ZipEntry, ZipInputStream}
import scala.collection.mutable
import scala.util.control.NonFatal

private[gtfs] final case class GtfsZipEntry(
    name: String,
    bytes: Option[Array[Byte]],
    inflatedBytes: Long
)

private[gtfs] object GtfsZip:
  private val SupportedTables = Set(
    "agency.txt",
    "stops.txt",
    "routes.txt",
    "trips.txt",
    "stop_times.txt",
    "calendar.txt",
    "calendar_dates.txt",
    "shapes.txt",
    "frequencies.txt",
    "feed_info.txt"
  )

  private val HarmlessOptionalTables =
    Set("translations.txt", "attributions.txt", "licenses.txt")
  private val ProvenanceTables = Set("attributions.txt", "licenses.txt")
  private val MaxProvenanceBytes = 64L * 1024
  private val LocalFileSignature = 0x04034b50L
  private val CentralFileSignature = 0x02014b50L
  private val EndSignature = 0x06054b50L
  private val DescriptorSignature = 0x08074b50L
  private val Zip64ExtraId = 0x0001

  def isSupportedTable(name: String): Boolean = SupportedTables.contains(name)

  def isHarmlessOptional(name: String): Boolean =
    HarmlessOptionalTables.contains(name)

  def isProvenanceTable(name: String): Boolean = ProvenanceTables.contains(name)

  private final case class EntryInfo(
      name: String,
      flags: Int,
      method: Int,
      crc32: Long,
      compressedBytes: Long,
      inflatedBytes: Long,
      localOffset: Long
  )

  private final class EntryReader(
      zip: ZipInputStream,
      entries: Vector[EntryInfo],
      limits: GtfsLimits,
      budget: GtfsReplayBudget
  ):
    private val byName =
      entries.iterator.map(entry => entry.name -> entry).toMap
    private val seen = mutable.HashSet.empty[String]
    private var totalInflated = 0L
    private var totalCsv = 0L
    private var finished = false

    def next(): Either[GtfsParseFailure, Option[GtfsZipEntry]] =
      if finished then Right(None)
      else
        try
          val entry = zip.getNextEntry
          if entry == null then
            finished = true
            if seen.size != entries.size then Left(malformedArchive)
            else Right(None)
          else
            val name = entry.getName
            byName.get(name) match
              case None =>
                finished = true
                Left(malformedArchive)
              case Some(info) if !seen.add(name) =>
                finished = true
                Left(malformedArchive)
              case Some(info) if entry.getMethod != info.method =>
                finished = true
                Left(malformedArchive)
              case Some(info) => readEntry(info)
        catch
          case NonFatal(_) =>
            finished = true
            Left(malformedArchive)

    private def readEntry(
        info: EntryInfo
    ): Either[GtfsParseFailure, Option[GtfsZipEntry]] =
      val retainsContent =
        SupportedTables.contains(info.name) || ProvenanceTables.contains(
          info.name
        )
      val output =
        if retainsContent then
          new ByteArrayOutputStream(math.min(info.inflatedBytes.toInt, 8192))
        else null
      val crc = new CRC32()
      val buffer = new Array[Byte](8192)
      var currentInflated = 0L
      var failure = Option.empty[GtfsParseFailure]
      var finishedEntry = false
      while !finishedEntry && failure.isEmpty do
        val count = zip.read(buffer)
        if count < 0 then finishedEntry = true
        else
          currentInflated += count
          totalInflated += count
          if currentInflated > limits.maxZipEntryInflatedBytes ||
            ProvenanceTables.contains(
              info.name
            ) && currentInflated > MaxProvenanceBytes ||
            totalInflated > limits.maxTotalInflatedBytes ||
            !budget.addInflatedBytes(count.toLong)
          then failure = Some(limitFailure)
          else
            if info.name.endsWith(".txt") then
              totalCsv += count
              if totalCsv > limits.maxCsvBytes then failure = Some(limitFailure)
            crc.update(buffer, 0, count)
            if output != null then output.write(buffer, 0, count)
      if failure.isEmpty then
        zip.closeEntry()
        if currentInflated != info.inflatedBytes || crc.getValue != info.crc32
        then failure = Some(malformedArchive)
      failure match
        case Some(error) =>
          finished = true
          Left(error)
        case None =>
          val bytes = Option(output).map(_.toByteArray)
          Right(Some(GtfsZipEntry(info.name, bytes, currentInflated)))

    private def malformedArchive: GtfsParseFailure = GtfsZip.malformedArchive
    private def limitFailure: GtfsParseFailure = GtfsZip.limitFailure

  def entries[F[_]: Async](
      bytes: Array[Byte],
      limits: GtfsLimits,
      budget: GtfsReplayBudget
  ): Stream[F, Either[GtfsParseFailure, GtfsZipEntry]] =
    val F = Async[F]
    Stream.eval(F.blocking(inspect(bytes, limits))).flatMap {
      case Left(error)      => Stream.emit(Left(error)).covary[F]
      case Right(directory) =>
        val acquire = F.blocking {
          val zip =
            new ZipInputStream(
              new ByteArrayInputStream(bytes),
              StandardCharsets.UTF_8
            )
          new EntryReader(zip, directory, limits, budget) -> zip
        }
        Stream
          .resource(
            Resource.make(acquire) { case (_, zip) => F.blocking(zip.close()) }
          )
          .flatMap { case (reader, _) =>
            Stream.unfoldEval(reader) { current =>
              F.blocking(current.next()).map {
                case Left(error)        => Some(Left(error) -> current)
                case Right(None)        => None
                case Right(Some(entry)) => Some(Right(entry) -> current)
              }
            }
          }
    }

  private def inspect(
      bytes: Array[Byte],
      limits: GtfsLimits
  ): Either[GtfsParseFailure, Vector[EntryInfo]] =
    try Right(inspectOrAbort(bytes, limits))
    catch
      case abort: GtfsParseAbort => Left(abort.failure)
      case NonFatal(_)           => Left(malformedArchive)

  private def inspectOrAbort(
      bytes: Array[Byte],
      limits: GtfsLimits
  ): Vector[EntryInfo] =
    if bytes == null || bytes.length.toLong > limits.maxCompressedZipBytes then
      throw GtfsParseAbort(limitFailure)
    val endOffset = findEndRecord(bytes)
    val diskNumber = u16(bytes, endOffset + 4)
    val centralDisk = u16(bytes, endOffset + 6)
    val entriesOnDisk = u16(bytes, endOffset + 8)
    val entryCount = u16(bytes, endOffset + 10)
    val centralSize = u32(bytes, endOffset + 12)
    val centralOffset = u32(bytes, endOffset + 16)
    val commentLength = u16(bytes, endOffset + 20)
    if diskNumber != 0 || centralDisk != 0 || entriesOnDisk != entryCount ||
      entryCount == 0xffff || centralSize == 0xffffffffL ||
      centralOffset == 0xffffffffL || entryCount > limits.maxZipEntries ||
      endOffset + 22 + commentLength != bytes.length ||
      centralOffset + centralSize > endOffset
    then throw GtfsParseAbort(malformedArchive)

    val names = mutable.HashSet.empty[String]
    val entries = Vector.newBuilder[EntryInfo]
    var cursor = centralOffset.toInt
    var totalDeclaredInflated = 0L
    var totalDeclaredCsv = 0L
    var index = 0
    while index < entryCount do
      requireRange(bytes, cursor, 46)
      if u32(bytes, cursor) != CentralFileSignature then
        throw GtfsParseAbort(malformedArchive)
      val madeBy = u16(bytes, cursor + 4) >>> 8
      val flags = u16(bytes, cursor + 8)
      val method = u16(bytes, cursor + 10)
      val crc = u32(bytes, cursor + 16)
      val compressed = u32(bytes, cursor + 20)
      val inflated = u32(bytes, cursor + 24)
      val nameLength = u16(bytes, cursor + 28)
      val extraLength = u16(bytes, cursor + 30)
      val commentSize = u16(bytes, cursor + 32)
      val diskStart = u16(bytes, cursor + 34)
      val externalAttributes = u32(bytes, cursor + 38)
      val localOffset = u32(bytes, cursor + 42)
      val recordLength = 46 + nameLength + extraLength + commentSize
      requireRange(bytes, cursor, recordLength)
      if nameLength == 0 || nameLength > 255 || diskStart != 0 ||
        (flags & 0x0041) != 0 || (flags & ~0x080e) != 0 ||
        (method != ZipEntry.STORED && method != ZipEntry.DEFLATED) ||
        compressed == 0xffffffffL || inflated == 0xffffffffL ||
        localOffset == 0xffffffffL || hasZip64Extra(
          bytes,
          cursor + 46 + nameLength,
          extraLength
        )
      then throw GtfsParseAbort(malformedArchive)

      val nameBytes = bytes.slice(cursor + 46, cursor + 46 + nameLength)
      if nameBytes.exists(value => (value & 0x80) != 0 || value == 0) then
        throw GtfsParseAbort(malformedArchive)
      val name = new String(nameBytes, StandardCharsets.US_ASCII)
      validateEntryName(name)
      val folded = name.toLowerCase(Locale.ROOT)
      if !names.add(folded) then throw GtfsParseAbort(malformedArchive)

      val unixMode = (externalAttributes >>> 16).toInt & 0xffff
      val unixKind = unixMode & 0xf000
      if madeBy == 3 && (unixKind == 0xa000 ||
          (unixKind != 0 && unixKind != 0x8000))
      then throw GtfsParseAbort(malformedArchive)

      if inflated > limits.maxZipEntryInflatedBytes ||
        compressed > limits.maxCompressedZipBytes
      then throw GtfsParseAbort(limitFailure)
      totalDeclaredInflated = checkedAdd(totalDeclaredInflated, inflated)
      if totalDeclaredInflated > limits.maxTotalInflatedBytes then
        throw GtfsParseAbort(limitFailure)
      if name.endsWith(".txt") then
        totalDeclaredCsv = checkedAdd(totalDeclaredCsv, inflated)
        if totalDeclaredCsv > limits.maxCsvBytes then
          throw GtfsParseAbort(limitFailure)

      validateLocalEntry(
        bytes,
        centralOffset,
        localOffset,
        nameBytes,
        flags,
        method,
        crc,
        compressed,
        inflated
      )
      entries += EntryInfo(
        name,
        flags,
        method,
        crc,
        compressed,
        inflated,
        localOffset
      )
      cursor += recordLength
      index += 1

    if cursor.toLong != centralOffset + centralSize then
      throw GtfsParseAbort(malformedArchive)
    entries.result().sortBy(_.localOffset)

  private def validateLocalEntry(
      bytes: Array[Byte],
      centralOffset: Long,
      localOffset: Long,
      centralName: Array[Byte],
      centralFlags: Int,
      centralMethod: Int,
      centralCrc: Long,
      centralCompressed: Long,
      centralInflated: Long
  ): Unit =
    if localOffset >= centralOffset || localOffset > Int.MaxValue then
      throw GtfsParseAbort(malformedArchive)
    val offset = localOffset.toInt
    requireRange(bytes, offset, 30)
    if u32(bytes, offset) != LocalFileSignature then
      throw GtfsParseAbort(malformedArchive)
    val flags = u16(bytes, offset + 6)
    val method = u16(bytes, offset + 8)
    val crc = u32(bytes, offset + 14)
    val compressed = u32(bytes, offset + 18)
    val inflated = u32(bytes, offset + 22)
    val nameLength = u16(bytes, offset + 26)
    val extraLength = u16(bytes, offset + 28)
    requireRange(bytes, offset + 30, nameLength + extraLength)
    val localName = bytes.slice(offset + 30, offset + 30 + nameLength)
    if !localName.sameElements(centralName) || flags != centralFlags ||
      method != centralMethod ||
      hasZip64Extra(bytes, offset + 30 + nameLength, extraLength)
    then throw GtfsParseAbort(malformedArchive)
    val descriptorPresent = (flags & 0x0008) != 0
    if !descriptorPresent &&
      (crc != centralCrc || compressed != centralCompressed || inflated != centralInflated)
    then throw GtfsParseAbort(malformedArchive)
    if descriptorPresent &&
      ((crc != 0 && crc != centralCrc) ||
        (compressed != 0 && compressed != centralCompressed) ||
        (inflated != 0 && inflated != centralInflated))
    then throw GtfsParseAbort(malformedArchive)

    val dataOffset = offset.toLong + 30L + nameLength + extraLength
    val dataEnd = dataOffset + centralCompressed
    if dataEnd > centralOffset then throw GtfsParseAbort(malformedArchive)
    if descriptorPresent then
      var descriptor = dataEnd.toInt
      requireRange(bytes, descriptor, 12)
      if u32(bytes, descriptor) == DescriptorSignature then descriptor += 4
      requireRange(bytes, descriptor, 12)
      if u32(bytes, descriptor) != centralCrc ||
        u32(bytes, descriptor + 4) != centralCompressed ||
        u32(bytes, descriptor + 8) != centralInflated
      then throw GtfsParseAbort(malformedArchive)

  private def findEndRecord(bytes: Array[Byte]): Int =
    if bytes == null || bytes.length < 22 then
      throw GtfsParseAbort(malformedArchive)
    val earliest = math.max(0, bytes.length - 22 - 65535)
    var cursor = bytes.length - 22
    while cursor >= earliest && u32(bytes, cursor) != EndSignature do
      cursor -= 1
    if cursor < earliest then throw GtfsParseAbort(malformedArchive)
    cursor

  private def validateEntryName(name: String): Unit =
    val segments = name.split("/", -1)
    if name.isEmpty || name.startsWith("/") || name.contains('\\') ||
      name.contains(':') || segments.length != 1 ||
      segments.exists(segment =>
        segment.isEmpty || segment == "." || segment == ".."
      )
    then throw GtfsParseAbort(malformedArchive)

  private def hasZip64Extra(
      bytes: Array[Byte],
      start: Int,
      length: Int
  ): Boolean =
    var cursor = start
    val end = start + length
    while cursor + 4 <= end do
      val id = u16(bytes, cursor)
      val size = u16(bytes, cursor + 2)
      if id == Zip64ExtraId then return true
      cursor += 4 + size
    cursor != end

  private def checkedAdd(left: Long, right: Long): Long =
    try Math.addExact(left, right)
    catch case _: ArithmeticException => throw GtfsParseAbort(limitFailure)

  private def requireRange(bytes: Array[Byte], offset: Int, length: Int): Unit =
    if offset < 0 || length < 0 || offset.toLong + length > bytes.length then
      throw GtfsParseAbort(malformedArchive)

  private def u16(bytes: Array[Byte], offset: Int): Int =
    requireRange(bytes, offset, 2)
    (bytes(offset) & 0xff) | ((bytes(offset + 1) & 0xff) << 8)

  private def u32(bytes: Array[Byte], offset: Int): Long =
    requireRange(bytes, offset, 4)
    (bytes(offset).toLong & 0xffL) |
      ((bytes(offset + 1).toLong & 0xffL) << 8) |
      ((bytes(offset + 2).toLong & 0xffL) << 16) |
      ((bytes(offset + 3).toLong & 0xffL) << 24)

  private val malformedArchive =
    GtfsParseFailure(
      GtfsDiagnostic(None, None, None, GtfsFailureCategory.Malformed)
    )
  private val limitFailure =
    GtfsParseFailure(
      GtfsDiagnostic(None, None, None, GtfsFailureCategory.LimitExceeded)
    )
