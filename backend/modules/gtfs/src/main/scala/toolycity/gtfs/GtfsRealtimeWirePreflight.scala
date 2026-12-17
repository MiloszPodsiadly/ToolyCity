package toolycity.gtfs

import com.google.protobuf.{CodedInputStream, WireFormat}
import com.google.protobuf.Descriptors.{Descriptor, FieldDescriptor}
import com.google.transit.realtime.GtfsRealtime
import scala.util.control.NonFatal

/** Bounds protobuf wire work before the generated parser can materialize it. */
private[gtfs] object GtfsRealtimeWirePreflight:
  private final case class Rejected(category: GtfsFailureCategory)
      extends RuntimeException(null, null, false, false)

  private final class Budget(bytes: Int, limits: GtfsLimits):
    private var workItems = 0
    private var repeatedValues = 0
    private var entities = 0

    def workItem(): Unit =
      workItems = increment(workItems, limits.maxRealtimeWireItems)
      if ((workItems & 0xff) == 0 && Thread.currentThread().isInterrupted) then
        throw new InterruptedException("protobuf preflight interrupted")

    def repeatedValue(field: FieldDescriptor): Unit =
      repeatedValues = increment(repeatedValues, limits.maxRepeatedValues)
      if field.getContainingType == GtfsRealtime.FeedMessage.getDescriptor &&
        field.getNumber == 2
      then entities = increment(entities, limits.maxRealtimeEntities)

    private def increment(current: Int, maximum: Int): Int =
      val next = try Math.addExact(current, 1)
      catch
        case _: ArithmeticException => reject(GtfsFailureCategory.LimitExceeded)
      if next > maximum then reject(GtfsFailureCategory.LimitExceeded)
      next

    def remaining(input: CodedInputStream): Long =
      val untilLimit = input.getBytesUntilLimit
      if untilLimit >= 0 then untilLimit.toLong
      else bytes.toLong - input.getTotalBytesRead.toLong

  def decode[A](
      bytes: Array[Byte],
      limits: GtfsLimits
  )(materialize: => A): Either[GtfsFailureCategory, A] =
    preflight(bytes, limits).flatMap { _ =>
      try Right(materialize)
      catch case NonFatal(_) => Left(GtfsFailureCategory.Malformed)
    }

  private def preflight(
      bytes: Array[Byte],
      limits: GtfsLimits
  ): Either[GtfsFailureCategory, Unit] =
    try
      val input = CodedInputStream.newInstance(bytes)
      input.setSizeLimit(bytes.length)
      input.setRecursionLimit(limits.maxRealtimeNestingDepth)
      val budget = new Budget(bytes.length, limits)
      scanMessage(
        input,
        GtfsRealtime.FeedMessage.getDescriptor,
        0,
        budget,
        limits
      )
      if input.isAtEnd then Right(()) else Left(GtfsFailureCategory.Malformed)
    catch
      case rejected: Rejected => Left(rejected.category)
      case NonFatal(_)        => Left(GtfsFailureCategory.Malformed)

  private def scanMessage(
      input: CodedInputStream,
      descriptor: Descriptor,
      depth: Int,
      budget: Budget,
      limits: GtfsLimits
  ): Unit =
    if depth > limits.maxRealtimeNestingDepth then
      reject(GtfsFailureCategory.LimitExceeded)
    while !input.isAtEnd do
      val tag = input.readTag()
      if tag == 0 then reject(GtfsFailureCategory.Malformed)
      budget.workItem()
      val number = WireFormat.getTagFieldNumber(tag)
      val wireType = WireFormat.getTagWireType(tag)
      if number == 0 then reject(GtfsFailureCategory.Malformed)
      val field = descriptor.findFieldByNumber(number)
      if field == null || !matchesWireType(field, wireType) then
        skipUnknown(input, number, wireType, depth, budget, limits)
      else
        val packed = field.isRepeated && isPackable(field.getType) &&
          wireType == WireFormat.WIRETYPE_LENGTH_DELIMITED
        if field.isRepeated && !packed then budget.repeatedValue(field)
        scanKnown(input, field, wireType, depth, budget, limits)

  private def matchesWireType(field: FieldDescriptor, wireType: Int): Boolean =
    val expected = field.getType match
      case FieldDescriptor.Type.DOUBLE | FieldDescriptor.Type.FIXED64 |
          FieldDescriptor.Type.SFIXED64 =>
        WireFormat.WIRETYPE_FIXED64
      case FieldDescriptor.Type.FLOAT | FieldDescriptor.Type.FIXED32 |
          FieldDescriptor.Type.SFIXED32 =>
        WireFormat.WIRETYPE_FIXED32
      case FieldDescriptor.Type.STRING | FieldDescriptor.Type.BYTES |
          FieldDescriptor.Type.MESSAGE =>
        WireFormat.WIRETYPE_LENGTH_DELIMITED
      case FieldDescriptor.Type.GROUP => WireFormat.WIRETYPE_START_GROUP
      case _                          => WireFormat.WIRETYPE_VARINT
    wireType == expected ||
    (field.isRepeated && isPackable(field.getType) &&
      wireType == WireFormat.WIRETYPE_LENGTH_DELIMITED)

  private def scanKnown(
      input: CodedInputStream,
      field: FieldDescriptor,
      wireType: Int,
      depth: Int,
      budget: Budget,
      limits: GtfsLimits
  ): Unit =
    if field.isRepeated && isPackable(field.getType) &&
      wireType == WireFormat.WIRETYPE_LENGTH_DELIMITED
    then scanPacked(input, field, budget, limits)
    else
      field.getType match
        case FieldDescriptor.Type.MESSAGE =>
          val length = readLength(input, budget)
          val nestedDepth = depth + 1
          if nestedDepth > limits.maxRealtimeNestingDepth then
            reject(GtfsFailureCategory.LimitExceeded)
          val oldLimit = input.pushLimit(length)
          scanMessage(input, field.getMessageType, nestedDepth, budget, limits)
          if !input.isAtEnd then reject(GtfsFailureCategory.Malformed)
          input.popLimit(oldLimit)
        case FieldDescriptor.Type.STRING | FieldDescriptor.Type.BYTES =>
          val length = readLength(input, budget)
          if length > limits.maxStringBytes then
            reject(GtfsFailureCategory.LimitExceeded)
          input.skipRawBytes(length)
        case FieldDescriptor.Type.GROUP =>
          skipGroup(input, field.getNumber, depth, budget, limits)
        case _ => consumeScalar(input, field.getType)

  private def scanPacked(
      input: CodedInputStream,
      field: FieldDescriptor,
      budget: Budget,
      limits: GtfsLimits
  ): Unit =
    val length = readLength(input, budget)
    val oldLimit = input.pushLimit(length)
    while !input.isAtEnd do
      budget.workItem()
      budget.repeatedValue(field)
      consumeScalar(input, field.getType)
    input.popLimit(oldLimit)

  private def consumeScalar(
      input: CodedInputStream,
      fieldType: FieldDescriptor.Type
  ): Unit = fieldType match
    case FieldDescriptor.Type.DOUBLE | FieldDescriptor.Type.FIXED64 |
        FieldDescriptor.Type.SFIXED64 =>
      input.readRawLittleEndian64()
    case FieldDescriptor.Type.FLOAT | FieldDescriptor.Type.FIXED32 |
        FieldDescriptor.Type.SFIXED32 =>
      input.readRawLittleEndian32()
    case _ => input.readRawVarint64()

  private def isPackable(fieldType: FieldDescriptor.Type): Boolean =
    fieldType != FieldDescriptor.Type.STRING &&
      fieldType != FieldDescriptor.Type.BYTES &&
      fieldType != FieldDescriptor.Type.MESSAGE &&
      fieldType != FieldDescriptor.Type.GROUP

  private def skipUnknown(
      input: CodedInputStream,
      fieldNumber: Int,
      wireType: Int,
      depth: Int,
      budget: Budget,
      limits: GtfsLimits
  ): Unit = wireType match
    case WireFormat.WIRETYPE_VARINT           => input.readRawVarint64()
    case WireFormat.WIRETYPE_FIXED64          => input.readRawLittleEndian64()
    case WireFormat.WIRETYPE_LENGTH_DELIMITED =>
      input.skipRawBytes(readLength(input, budget))
    case WireFormat.WIRETYPE_START_GROUP =>
      skipGroup(input, fieldNumber, depth, budget, limits)
    case WireFormat.WIRETYPE_END_GROUP => reject(GtfsFailureCategory.Malformed)
    case WireFormat.WIRETYPE_FIXED32   => input.readRawLittleEndian32()
    case _                             => reject(GtfsFailureCategory.Malformed)

  private def skipGroup(
      input: CodedInputStream,
      fieldNumber: Int,
      depth: Int,
      budget: Budget,
      limits: GtfsLimits
  ): Unit =
    val nestedDepth = depth + 1
    if nestedDepth > limits.maxRealtimeNestingDepth then
      reject(GtfsFailureCategory.LimitExceeded)
    var ended = false
    while !ended do
      if input.isAtEnd then reject(GtfsFailureCategory.Malformed)
      val tag = input.readTag()
      if tag == 0 then reject(GtfsFailureCategory.Malformed)
      budget.workItem()
      val nestedNumber = WireFormat.getTagFieldNumber(tag)
      val wireType = WireFormat.getTagWireType(tag)
      if nestedNumber == 0 then reject(GtfsFailureCategory.Malformed)
      if wireType == WireFormat.WIRETYPE_END_GROUP then
        if nestedNumber != fieldNumber then
          reject(GtfsFailureCategory.Malformed)
        ended = true
      else
        skipUnknown(input, nestedNumber, wireType, nestedDepth, budget, limits)

  private def readLength(input: CodedInputStream, budget: Budget): Int =
    val length = input.readRawVarint32()
    if length < 0 || length.toLong > budget.remaining(input) then
      reject(GtfsFailureCategory.Malformed)
    length

  private def reject(category: GtfsFailureCategory): Nothing =
    throw Rejected(category)
