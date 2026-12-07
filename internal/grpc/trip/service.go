package trip

import (
	"context"

	"google.golang.org/grpc"

	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/addposition"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/create"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/finish"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/get"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/listpositions"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/watchpositions"
)

type Service struct {
	tripv1.UnimplementedTripServiceServer

	creator   tripCreator
	reader    tripReader
	finisher  tripFinisher
	positions positionWriter
	route     positionReader
	watcher   *watchpositions.Handler
}

func New(creator tripCreator, reader tripReader, finisher tripFinisher, positions positionWriter, route positionReader, watcher *watchpositions.Handler) *Service {
	return &Service{creator: creator, reader: reader, finisher: finisher, positions: positions, route: route, watcher: watcher}
}

func (s *Service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return create.Handle(ctx, req, s.creator.Create)
}

func (s *Service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return get.Handle(ctx, req, s.reader.Get)
}

func (s *Service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return finish.Handle(ctx, req, s.finisher.Finish)
}

func (s *Service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return addposition.Handle(ctx, req, s.positions.Save)
}

func (s *Service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return listpositions.Handle(ctx, req, s.route.ListFiltered)
}

func (s *Service) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.watcher.Watch(req, stream)
}
