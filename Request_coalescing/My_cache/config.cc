#include "source/extensions/filters/http/My_cache/config.h"

#include <memory>

#include "envoy/registry/registry.h"

#include "source/extensions/filters/http/My_cache/filter.h"

namespace Envoy {
namespace Extensions {
namespace HttpFilters {
namespace MyCacheFilter {

absl::StatusOr<Http::FilterFactoryCb>
MyCacheFilterFactory::createFilterFactoryFromProto(const Protobuf::Message&, const std::string&,
                                                   Server::Configuration::FactoryContext&) {
  auto cache = std::make_shared<SharedCache>();

  return [cache](Http::FilterChainFactoryCallbacks& callbacks) -> void {
    callbacks.addStreamFilter(std::make_shared<MyFilter>(cache));
  };
}

ProtobufTypes::MessagePtr MyCacheFilterFactory::createEmptyConfigProto() {
  return std::make_unique<Protobuf::Struct>();
}

REGISTER_FACTORY(MyCacheFilterFactory, Server::Configuration::NamedHttpFilterConfigFactory);

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy
