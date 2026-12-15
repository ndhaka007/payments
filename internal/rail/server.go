package rail

import (
	"context"

	railv1 "github.com/ndhaka007/payments/gen/rail/v1"
)

// Server implements railv1.RailServiceServer directly inside the rail domain package.
type Server struct {
	railv1.UnimplementedRailServiceServer
	registry *Registry
}

func NewServer(registry *Registry) *Server {
	return &Server{registry: registry}
}

func (s *Server) ListRails(_ context.Context, _ *railv1.ListRailsRequest) (*railv1.ListRailsResponse, error) {
	adapters := s.registry.List()
	out := make([]*railv1.RailCapability, 0, len(adapters))
	for _, a := range adapters {
		c := a.Capabilities()
		out = append(out, &railv1.RailCapability{
			RailId:                 c.RailID,
			RailType:               string(c.RailType),
			SupportedAssets:        c.SupportedAssets,
			SupportsPayin:          c.SupportsPayin,
			SupportsPayout:         c.SupportsPayout,
			SupportsHostedRedirect: c.SupportsHostedRedirect,
			SettlementModel:        c.SettlementModel,
		})
	}
	return &railv1.ListRailsResponse{Rails: out}, nil
}
