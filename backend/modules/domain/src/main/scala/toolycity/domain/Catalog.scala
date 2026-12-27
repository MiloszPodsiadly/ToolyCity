package toolycity.domain

import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId

final class Region private (val id: RegionId, val name: Option[String]):
  override def equals(other: Any): Boolean = other match
    case that: Region => id == that.id
    case _            => false
  override def hashCode(): Int = id.hashCode

object Region:
  def from(id: RegionId, name: Option[String]): Either[DomainError, Region] =
    if IdentifierValidation.isNull(id) then Left(InvalidCatalog("region id"))
    else
      CatalogValidation
        .optionalName(name, "region name")
        .map(_ => new Region(id, name))

final class City private (
    val id: CityId,
    val regionId: RegionId,
    val name: Option[String]
):
  override def equals(other: Any): Boolean = other match
    case that: City => id == that.id
    case _          => false
  override def hashCode(): Int = id.hashCode

object City:
  def from(
      id: CityId,
      regionId: RegionId,
      name: Option[String]
  ): Either[DomainError, City] =
    if IdentifierValidation.isNull(id) || IdentifierValidation.isNull(regionId)
    then Left(InvalidCatalog("city identity and region"))
    else
      CatalogValidation
        .optionalName(name, "city name")
        .map(_ => new City(id, regionId, name))

final class Network private (val id: NetworkId, val name: Option[String]):
  override def equals(other: Any): Boolean = other match
    case that: Network => id == that.id
    case _             => false
  override def hashCode(): Int = id.hashCode

object Network:
  def from(id: NetworkId, name: Option[String]): Either[DomainError, Network] =
    if IdentifierValidation.isNull(id) then Left(InvalidCatalog("network id"))
    else
      CatalogValidation
        .optionalName(name, "network name")
        .map(_ => new Network(id, name))

final class Provider private (val id: ProviderId, val name: Option[String]):
  override def equals(other: Any): Boolean = other match
    case that: Provider => id == that.id
    case _              => false
  override def hashCode(): Int = id.hashCode

object Provider:
  def from(
      id: ProviderId,
      name: Option[String]
  ): Either[DomainError, Provider] =
    if IdentifierValidation.isNull(id) then Left(InvalidCatalog("provider id"))
    else
      CatalogValidation
        .optionalName(name, "provider name")
        .map(_ => new Provider(id, name))

final class NetworkCity private (val networkId: NetworkId, val cityId: CityId):
  override def equals(other: Any): Boolean = other match
    case that: NetworkCity =>
      networkId == that.networkId && cityId == that.cityId
    case _ => false
  override def hashCode(): Int = (networkId, cityId).hashCode()

object NetworkCity:
  def from(
      networkId: NetworkId,
      cityId: CityId
  ): Either[DomainError, NetworkCity] =
    if IdentifierValidation.isNull(networkId) || IdentifierValidation.isNull(
        cityId
      )
    then Left(InvalidCatalog("network-city relationship"))
    else Right(new NetworkCity(networkId, cityId))

final class NetworkOperator private (
    val networkId: NetworkId,
    val operatorId: OperatorId
):
  override def equals(other: Any): Boolean = other match
    case that: NetworkOperator =>
      networkId == that.networkId && operatorId == that.operatorId
    case _ => false
  override def hashCode(): Int = (networkId, operatorId).hashCode()

object NetworkOperator:
  def from(
      networkId: NetworkId,
      operatorId: OperatorId
  ): Either[DomainError, NetworkOperator] =
    if IdentifierValidation.isNull(networkId) || IdentifierValidation.isNull(
        operatorId
      )
    then Left(InvalidCatalog("network-operator relationship"))
    else Right(new NetworkOperator(networkId, operatorId))

final class ProviderNetwork private (
    val providerId: ProviderId,
    val networkId: NetworkId
):
  override def equals(other: Any): Boolean = other match
    case that: ProviderNetwork =>
      providerId == that.providerId && networkId == that.networkId
    case _ => false
  override def hashCode(): Int = (providerId, networkId).hashCode()

object ProviderNetwork:
  def from(
      providerId: ProviderId,
      networkId: NetworkId
  ): Either[DomainError, ProviderNetwork] =
    if IdentifierValidation.isNull(providerId) || IdentifierValidation.isNull(
        networkId
      )
    then Left(InvalidCatalog("provider-network relationship"))
    else Right(new ProviderNetwork(providerId, networkId))

final class Agency private (
    val id: AgencyId,
    val name: Option[String],
    val timeZone: Option[ZoneId]
):
  override def equals(other: Any): Boolean = other match
    case that: Agency => id == that.id
    case _            => false
  override def hashCode(): Int = id.hashCode

object Agency:
  def from(
      id: AgencyId,
      name: Option[String],
      timeZone: Option[ZoneId] = None
  ): Either[DomainError, Agency] =
    if IdentifierValidation.isNull(id) || timeZone == null then
      Left(InvalidCatalog("agency fields"))
    else
      CatalogValidation
        .optionalName(name, "agency name")
        .flatMap { _ =>
          if timeZone.exists(IdentifierValidation.isNull) then
            Left(InvalidCatalog("agency timezone"))
          else Right(new Agency(id, name, timeZone))
        }

final class Operator private (val id: OperatorId, val name: Option[String]):
  override def equals(other: Any): Boolean = other match
    case that: Operator => id == that.id
    case _              => false
  override def hashCode(): Int = id.hashCode

object Operator:
  def from(
      id: OperatorId,
      name: Option[String]
  ): Either[DomainError, Operator] =
    if IdentifierValidation.isNull(id) then Left(InvalidCatalog("operator id"))
    else
      CatalogValidation
        .optionalName(name, "operator name")
        .map(_ => new Operator(id, name))

private object CatalogValidation:
  def optionalName(
      value: Option[String],
      field: String
  ): Either[DomainError, Unit] =
    if value == null || value.exists(_ == null) then Left(InvalidCatalog(field))
    else Right(())

enum TransportMode:
  case Tram
  case Metro
  case Rail
  case Bus
  case Ferry
  case CableCar
  case Gondola
  case Funicular
  case Trolleybus
  case Other(sourceCode: String)
  case Unknown

object TransportMode:
  private[domain] def containsNullValue(value: TransportMode): Boolean =
    value match
      case Other(sourceCode) => sourceCode == null
      case _                 => false

final class Route private (
    val id: RouteId,
    val name: Option[String],
    val shortName: Option[String],
    val mode: TransportMode,
    val directionId: Option[DirectionId],
    val agencyId: Option[AgencyId]
)

object Route:
  def from(
      id: RouteId,
      name: Option[String],
      shortName: Option[String],
      mode: TransportMode,
      directionId: Option[DirectionId],
      agencyId: Option[AgencyId] = None
  ): Either[DomainError, Route] =
    val optionalValues = Vector(name, shortName, directionId, agencyId)
    if IdentifierValidation.isNull(id) || mode == null || optionalValues.exists(
        _ == null
      )
    then Left(InvalidSchedule("route fields must be present"))
    else if optionalValues.exists(_.exists(IdentifierValidation.isNull)) then
      Left(InvalidSchedule("route optional values must not be null"))
    else if TransportMode.containsNullValue(mode) then
      Left(InvalidSchedule("route mode source code must not be null"))
    else if directionId.exists(IdentifierValidation.isNull) || agencyId.exists(
        IdentifierValidation.isNull
      )
    then Left(InvalidSchedule("route references must not be null"))
    else if directionId.exists(_.namespace != id.namespace) then
      Left(InconsistentReference("route direction"))
    else if agencyId.exists(_.namespace != id.namespace) then
      Left(InconsistentReference("route agency"))
    else Right(new Route(id, name, shortName, mode, directionId, agencyId))

final class StopArea private (
    val id: StopAreaId,
    val name: Option[String],
    val position: Option[GeoPosition],
    val wheelchairBoarding: Option[AccessibilityStatus]
):
  override def equals(other: Any): Boolean = other match
    case that: StopArea => id == that.id
    case _              => false
  override def hashCode(): Int = id.hashCode

object StopArea:
  def from(
      id: StopAreaId,
      name: Option[String],
      position: Option[GeoPosition],
      wheelchairBoarding: Option[AccessibilityStatus] = None
  ): Either[DomainError, StopArea] =
    if IdentifierValidation.isNull(id) || position == null ||
      wheelchairBoarding == null
    then Left(InvalidCatalog("stop area fields"))
    else
      CatalogValidation.optionalName(name, "stop area name").flatMap { _ =>
        if position.exists(IdentifierValidation.isNull) ||
          wheelchairBoarding.exists(IdentifierValidation.isNull) ||
          wheelchairBoarding.exists(AccessibilityStatus.containsNullValue)
        then Left(InvalidCatalog("stop area optional values"))
        else Right(new StopArea(id, name, position, wheelchairBoarding))
      }

enum AccessibilityStatus:
  case Accessible
  case NotAccessible
  case InheritedFromParent
  case Unknown
  case Other(sourceCode: String)

object AccessibilityStatus:
  private[domain] def containsNullValue(value: AccessibilityStatus): Boolean =
    value match
      case Other(sourceCode) => sourceCode == null
      case _                 => false

final class Stop private (
    val id: StopId,
    val name: Option[String],
    val position: Option[GeoPosition],
    val parentAreaId: Option[StopAreaId],
    val wheelchairBoarding: Option[AccessibilityStatus]
)

object Stop:
  def from(
      id: StopId,
      name: Option[String],
      position: Option[GeoPosition],
      parentAreaId: Option[StopAreaId],
      wheelchairBoarding: Option[AccessibilityStatus]
  ): Either[DomainError, Stop] =
    val optionalValues =
      Vector(name, position, parentAreaId, wheelchairBoarding)
    if IdentifierValidation.isNull(
        id
      ) || optionalValues.exists(_ == null)
    then Left(InvalidSchedule("stop fields must be present"))
    else if optionalValues.exists(_.exists(IdentifierValidation.isNull)) ||
      wheelchairBoarding.exists(AccessibilityStatus.containsNullValue)
    then Left(InvalidSchedule("stop optional values must not be null"))
    else if parentAreaId.exists(_.namespace != id.namespace) then
      Left(InconsistentReference("stop parent area"))
    else Right(new Stop(id, name, position, parentAreaId, wheelchairBoarding))

final class EffectivePeriod private (val start: LocalDate, val end: LocalDate):
  override def equals(other: Any): Boolean =
    other match
      case that: EffectivePeriod => start == that.start && end == that.end
      case _                     => false

  override def hashCode(): Int = (start, end).hashCode()

object EffectivePeriod:
  def from(
      start: LocalDate,
      end: LocalDate
  ): Either[DomainError, EffectivePeriod] =
    if start == null || end == null then
      Left(InvalidSchedule("effective period dates must be present"))
    else if start.isAfter(end) then
      Left(InvalidSchedule("effective period start must not be after end"))
    else Right(new EffectivePeriod(start, end))

final class ScheduleVersion private (
    val id: ScheduleVersionId,
    val sourceVersionLabel: Option[String],
    val publishedAt: Option[Instant],
    val retrievedAt: Option[Instant],
    val effectivePeriod: Option[EffectivePeriod],
    val timeZone: Option[ZoneId],
    val sourceProvenance: Option[ScheduleSourceProvenance]
):
  def datasetId: DatasetId = id.datasetId

/** Version selection evidence captured by one repository statement. */
final case class ScheduleVersionSelection(
    activeVersionId: Option[ScheduleVersionId],
    sourceLabelMatches: Vector[ScheduleVersionId]
)

object ScheduleVersion:
  def from(
      id: ScheduleVersionId,
      sourceVersionLabel: Option[String],
      publishedAt: Option[Instant],
      retrievedAt: Option[Instant],
      effectivePeriod: Option[EffectivePeriod],
      timeZone: Option[ZoneId] = None,
      sourceProvenance: Option[ScheduleSourceProvenance] = None
  ): Either[DomainError, ScheduleVersion] =
    if id == null || sourceVersionLabel == null || publishedAt == null || retrievedAt == null || effectivePeriod == null || timeZone == null || sourceProvenance == null
    then Left(InvalidSchedule("schedule version fields must be present"))
    else if sourceProvenance.exists(_ == null) || sourceVersionLabel.exists(
        IdentifierValidation.isNull
      ) || publishedAt.exists(IdentifierValidation.isNull) || retrievedAt
        .exists(IdentifierValidation.isNull) || effectivePeriod.exists(
        IdentifierValidation.isNull
      ) || timeZone.exists(IdentifierValidation.isNull)
    then
      Left(InvalidSchedule("schedule version optional values must not be null"))
    else
      Right(
        new ScheduleVersion(
          id,
          sourceVersionLabel,
          publishedAt,
          retrievedAt,
          effectivePeriod,
          timeZone,
          sourceProvenance
        )
      )
