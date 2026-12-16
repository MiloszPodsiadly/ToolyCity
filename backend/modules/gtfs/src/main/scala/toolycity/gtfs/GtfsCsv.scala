package toolycity.gtfs

import cats.effect.Async
import cats.syntax.all.*
import fs2.Stream
import fs2.data.csv.lowlevel
import java.nio.ByteBuffer
import java.nio.charset.{
  CharacterCodingException,
  CodingErrorAction,
  StandardCharsets
}

private[gtfs] object GtfsCsv:
  def foreachRow[F[_]: Async](
      file: String,
      bytes: Array[Byte],
      limits: GtfsLimits,
      requiredHeaders: Set[String],
      supportedHeaders: Set[String]
  )(
      consume: (Long, Map[String, String]) => Unit
  ): F[Either[GtfsParseFailure, Long]] =
    if bytes == null || bytes.length.toLong > limits.maxCsvBytes then
      Async[F].pure(
        Left(failure(file, None, None, GtfsFailureCategory.LimitExceeded))
      )
    else
      decodeUtf8(bytes) match
        case Left(_) =>
          Async[F].pure(
            Left(
              failure(file, None, None, GtfsFailureCategory.UnsupportedEncoding)
            )
          )
        case Right(decoded) =>
          val csv = if decoded.startsWith("\uFEFF") then decoded.substring(1)
          else decoded
          validateBounds(file, csv, limits) match
            case Left(error) => Async[F].pure(Left(error))
            case Right(_)    =>
              var headers = Option.empty[Vector[String]]
              var dataRows = 0L
              var rowFailure = Option.empty[GtfsParseFailure]
              val input = Stream
                .emits[F, String](csv.grouped(8192).toVector)
                .through(lowlevel.rows[F, String]())
                .evalMap { row =>
                  Async[F].delay {
                    if rowFailure.isEmpty then
                      val values = row.values.toList
                      headers match
                        case None =>
                          if values.isEmpty || values.exists(_.isEmpty) then
                            rowFailure = Some(
                              failure(
                                file,
                                Some(1L),
                                None,
                                GtfsFailureCategory.Malformed
                              )
                            )
                          else
                            val normalized = values.toVector
                            val validHeader = normalized.forall(isHeader)
                            if !validHeader || normalized.distinct.size != normalized.size
                            then
                              rowFailure = Some(
                                failure(
                                  file,
                                  Some(1L),
                                  None,
                                  GtfsFailureCategory.Malformed
                                )
                              )
                            else if !requiredHeaders.subsetOf(normalized.toSet)
                            then
                              rowFailure = Some(
                                failure(
                                  file,
                                  Some(1L),
                                  None,
                                  GtfsFailureCategory.Malformed
                                )
                              )
                            else if normalized.exists(header =>
                                !supportedHeaders.contains(header)
                              )
                            then
                              rowFailure = Some(
                                failure(
                                  file,
                                  Some(1L),
                                  normalized.find(header =>
                                    !supportedHeaders.contains(header)
                                  ),
                                  GtfsFailureCategory.UnsupportedSemantics
                                )
                              )
                            else headers = Some(normalized)
                        case Some(names) =>
                          val recordNumber = dataRows + 2L
                          if dataRows >= limits.maxLogicalRows then
                            rowFailure = Some(
                              failure(
                                file,
                                Some(recordNumber),
                                None,
                                GtfsFailureCategory.LimitExceeded
                              )
                            )
                          else if values.size != names.size then
                            rowFailure = Some(
                              failure(
                                file,
                                Some(recordNumber),
                                None,
                                GtfsFailureCategory.Malformed
                              )
                            )
                          else
                            dataRows += 1
                            val row = names.iterator.zip(values.iterator).toMap
                            try consume(recordNumber, row)
                            catch
                              case abort: GtfsParseAbort =>
                                rowFailure = Some(abort.failure)
                  }
                }
              input.compile.drain.attempt.map {
                case Left(_) =>
                  Left(failure(file, None, None, GtfsFailureCategory.Malformed))
                case Right(_) =>
                  rowFailure match
                    case Some(error)             => Left(error)
                    case None if headers.isEmpty =>
                      Left(
                        failure(file, None, None, GtfsFailureCategory.Malformed)
                      )
                    case None => Right(dataRows)
              }

  private def decodeUtf8(
      bytes: Array[Byte]
  ): Either[CharacterCodingException, String] =
    val decoder = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    try Right(decoder.decode(ByteBuffer.wrap(bytes)).toString)
    catch case error: CharacterCodingException => Left(error)

  private def validateBounds(
      file: String,
      csv: String,
      limits: GtfsLimits
  ): Either[GtfsParseFailure, Unit] =
    enum CsvState:
      case StartField
      case Unquoted
      case Quoted
      case AfterQuote

    var state = CsvState.StartField
    var fieldBytes = 0
    var recordBytes = 0L
    var columns = 1
    var index = 0
    var failure = Option.empty[GtfsParseFailure]

    def addBytes(value: Int): Unit =
      fieldBytes += value
      recordBytes += value
      if fieldBytes > limits.maxCsvFieldBytes ||
        recordBytes > limits.maxCsvRecordBytes
      then
        failure = Some(
          GtfsCsv.failure(file, None, None, GtfsFailureCategory.LimitExceeded)
        )

    def utf8Width(character: Char): Int =
      if character <= 0x7f then 1
      else if character <= 0x7ff then 2
      else if Character.isHighSurrogate(character) then 4
      else if Character.isLowSurrogate(character) then 0
      else 3

    def nextField(): Unit =
      fieldBytes = 0
      columns += 1
      state = CsvState.StartField
      if columns > limits.maxCsvColumns then
        failure = Some(
          GtfsCsv.failure(file, None, None, GtfsFailureCategory.LimitExceeded)
        )

    def nextRecord(newlineBytes: Int): Unit =
      recordBytes += newlineBytes
      if recordBytes > limits.maxCsvRecordBytes then
        failure = Some(
          GtfsCsv.failure(file, None, None, GtfsFailureCategory.LimitExceeded)
        )
      fieldBytes = 0
      recordBytes = 0L
      columns = 1
      state = CsvState.StartField

    while index < csv.length && failure.isEmpty do
      val character = csv.charAt(index)
      val next =
        if index + 1 < csv.length then csv.charAt(index + 1) else 0.toChar
      state match
        case CsvState.StartField =>
          character match
            case '"' =>
              addBytes(1)
              state = CsvState.Quoted
            case ',' =>
              addBytes(1)
              nextField()
            case '\r' =>
              nextRecord(if next == '\n' then 2 else 1)
              if next == '\n' then index += 1
            case '\n' => nextRecord(1)
            case _    =>
              addBytes(utf8Width(character))
              state = CsvState.Unquoted
        case CsvState.Unquoted =>
          character match
            case '"' =>
              failure = Some(
                GtfsCsv.failure(
                  file,
                  None,
                  None,
                  GtfsFailureCategory.Malformed
                )
              )
            case ',' =>
              addBytes(1)
              nextField()
            case '\r' =>
              nextRecord(if next == '\n' then 2 else 1)
              if next == '\n' then index += 1
            case '\n' => nextRecord(1)
            case _    => addBytes(utf8Width(character))
        case CsvState.Quoted =>
          if character == '"' then
            if next == '"' then
              addBytes(2)
              index += 1
            else
              addBytes(1)
              state = CsvState.AfterQuote
          else addBytes(utf8Width(character))
        case CsvState.AfterQuote =>
          character match
            case ',' =>
              addBytes(1)
              nextField()
            case '\r' =>
              nextRecord(if next == '\n' then 2 else 1)
              if next == '\n' then index += 1
            case '\n' => nextRecord(1)
            case _    =>
              failure = Some(
                GtfsCsv.failure(
                  file,
                  None,
                  None,
                  GtfsFailureCategory.Malformed
                )
              )
      index += 1

    if failure.isEmpty && state == CsvState.Quoted then
      failure = Some(
        GtfsCsv.failure(file, None, None, GtfsFailureCategory.Malformed)
      )
    failure.toLeft(())

  private def isHeader(value: String): Boolean =
    value.nonEmpty && value.length <= GtfsDiagnostic.MaxFieldNameLength &&
      value.head >= 'a' && value.head <= 'z' &&
      value.forall(character =>
        (character >= 'a' && character <= 'z') ||
          (character >= '0' && character <= '9') || character == '_'
      )

  private def failure(
      file: String,
      record: Option[Long],
      field: Option[String],
      category: GtfsFailureCategory
  ): GtfsParseFailure =
    GtfsParseFailure(GtfsDiagnostic(Some(file), record, field, category))

private[gtfs] final case class GtfsParseAbort(failure: GtfsParseFailure)
    extends RuntimeException(null, null, false, false)
