package toolycity.domain

private[domain] sealed trait EntityKind

private[domain] object EntityKind:
  sealed trait Agency extends EntityKind
  sealed trait Operator extends EntityKind
  sealed trait Route extends EntityKind
  sealed trait Stop extends EntityKind
  sealed trait StopArea extends EntityKind
  sealed trait Trip extends EntityKind
  sealed trait Vehicle extends EntityKind
  sealed trait Service extends EntityKind
  sealed trait Shape extends EntityKind
  sealed trait Alert extends EntityKind
  sealed trait Direction extends EntityKind

private[domain] final class ScopedSourceId[Kind] private (
    val namespace: SourceNamespace,
    val value: String,
    private val kind: String
):
  override def equals(other: Any): Boolean =
    other match
      case that: ScopedSourceId[?] =>
        kind == that.kind && namespace == that.namespace && value == that.value
      case _ => false

  override def hashCode(): Int = (kind, namespace, value).hashCode()

private[domain] object ScopedSourceId:
  def from[Kind](
      namespace: SourceNamespace,
      value: String,
      kind: String
  ): Either[DomainError, ScopedSourceId[Kind]] =
    if namespace == null then
      Left(
        InvalidIdentifier(
          s"${kind.toLowerCase} namespace",
          IdentifierProblem.Empty
        )
      )
    else
      IdentifierValidation
        .validate(value, s"${kind.toLowerCase} id")
        .map(new ScopedSourceId(namespace, _, kind))

opaque type AgencyId = ScopedSourceId[EntityKind.Agency]

object AgencyId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, AgencyId] =
    ScopedSourceId
      .from[EntityKind.Agency](namespace, value, "Agency")
      .map(identity)

  extension (id: AgencyId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type OperatorId = ScopedSourceId[EntityKind.Operator]

object OperatorId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, OperatorId] =
    ScopedSourceId
      .from[EntityKind.Operator](namespace, value, "Operator")
      .map(identity)

  extension (id: OperatorId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type RouteId = ScopedSourceId[EntityKind.Route]

object RouteId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, RouteId] =
    ScopedSourceId
      .from[EntityKind.Route](namespace, value, "Route")
      .map(identity)

  extension (id: RouteId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type StopId = ScopedSourceId[EntityKind.Stop]

object StopId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, StopId] =
    ScopedSourceId.from[EntityKind.Stop](namespace, value, "Stop").map(identity)

  extension (id: StopId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type StopAreaId = ScopedSourceId[EntityKind.StopArea]

object StopAreaId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, StopAreaId] =
    ScopedSourceId
      .from[EntityKind.StopArea](namespace, value, "Stop area")
      .map(identity)

  extension (id: StopAreaId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type TripId = ScopedSourceId[EntityKind.Trip]

object TripId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, TripId] =
    ScopedSourceId.from[EntityKind.Trip](namespace, value, "Trip").map(identity)

  extension (id: TripId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type VehicleId = ScopedSourceId[EntityKind.Vehicle]

object VehicleId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, VehicleId] =
    ScopedSourceId
      .from[EntityKind.Vehicle](namespace, value, "Vehicle")
      .map(identity)

  extension (id: VehicleId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type ServiceId = ScopedSourceId[EntityKind.Service]

object ServiceId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, ServiceId] =
    ScopedSourceId
      .from[EntityKind.Service](namespace, value, "Service")
      .map(identity)

  extension (id: ServiceId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type ShapeId = ScopedSourceId[EntityKind.Shape]

object ShapeId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, ShapeId] =
    ScopedSourceId
      .from[EntityKind.Shape](namespace, value, "Shape")
      .map(identity)

  extension (id: ShapeId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type AlertId = ScopedSourceId[EntityKind.Alert]

object AlertId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, AlertId] =
    ScopedSourceId
      .from[EntityKind.Alert](namespace, value, "Alert")
      .map(identity)

  extension (id: AlertId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value

opaque type DirectionId = ScopedSourceId[EntityKind.Direction]

object DirectionId:
  def from(
      namespace: SourceNamespace,
      value: String
  ): Either[DomainError, DirectionId] =
    ScopedSourceId
      .from[EntityKind.Direction](namespace, value, "Direction")
      .map(identity)

  extension (id: DirectionId)
    def namespace: SourceNamespace = id.namespace
    def value: String = id.value
