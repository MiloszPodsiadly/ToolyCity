package toolycity.domain

opaque type RegionId = String

object RegionId:
  def from(value: String): Either[DomainError, RegionId] =
    IdentifierValidation.validate(value, "region id")

  extension (id: RegionId) def value: String = id

opaque type CityId = String

object CityId:
  def from(value: String): Either[DomainError, CityId] =
    IdentifierValidation.validate(value, "city id")

  extension (id: CityId) def value: String = id

opaque type NetworkId = String

object NetworkId:
  def from(value: String): Either[DomainError, NetworkId] =
    IdentifierValidation.validate(value, "network id")

  extension (id: NetworkId) def value: String = id

opaque type ProviderId = String

object ProviderId:
  def from(value: String): Either[DomainError, ProviderId] =
    IdentifierValidation.validate(value, "provider id")

  extension (id: ProviderId) def value: String = id
