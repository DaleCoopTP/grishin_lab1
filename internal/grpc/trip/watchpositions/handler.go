package watchpositions

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/domainerror"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/convert"
	"github.com/DaleCoopTP/grishin_lab1/internal/positionstream"
)

type Handler struct {
	hub          *positionstream.Hub
	drainTimeout time.Duration
	getTrip      func(context.Context, uuid.UUID) (trip.Trip, error)
}

func New(hub *positionstream.Hub, drainTimeout time.Duration, getTrip func(context.Context, uuid.UUID) (trip.Trip, error)) *Handler {
	return &Handler{hub: hub, drainTimeout: drainTimeout, getTrip: getTrip}
}

func (h *Handler) Watch(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return domainerror.Status(err)
	}
	// Register first so a concurrent finish also closes this subscription.
	sub, err := h.hub.Subscribe(id)
	if err != nil {
		return streamStatus(err)
	}
	defer sub.Close()
	value, err := h.getTrip(stream.Context(), id)
	if err != nil {
		return domainerror.Status(err)
	}
	if value.Status != trip.StatusActive {
		return domainerror.Status(trip.ErrCompleted)
	}
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	return h.forward(stream, sub)
}

func (h *Handler) forward(stream grpc.ServerStreamingServer[tripv1.Position], sub *positionstream.Subscription) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	sent := make(chan error, 1)
	// A send may block on HTTP/2 flow control. Returning from the RPC closes
	// the transport stream and releases the sender.
	go func() { sent <- sendPositions(ctx, stream, sub.Updates()) }()
	select {
	case err := <-sent:
		return sendResult(sub, err)
	case <-sub.Done():
		if err := sub.Err(); err != nil {
			return streamStatus(err)
		}
		return h.drain(ctx, sent)
	case <-h.hub.Done():
		return streamStatus(positionstream.ErrClosed)
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (h *Handler) drain(ctx context.Context, sent <-chan error) error {
	timer := time.NewTimer(h.drainTimeout)
	defer timer.Stop()
	select {
	case err := <-sent:
		return err
	case <-timer.C:
		return status.Error(codes.ResourceExhausted, "position stream did not drain before deadline")
	case <-h.hub.Done():
		return streamStatus(positionstream.ErrClosed)
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func sendPositions(ctx context.Context, stream grpc.ServerStreamingServer[tripv1.Position], updates <-chan trip.Position) error {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case value, ok := <-updates:
			if !ok {
				return nil
			}
			if err := stream.Send(convert.Position(value)); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func sendResult(sub *positionstream.Subscription, err error) error {
	if cause := sub.Err(); cause != nil {
		return streamStatus(cause)
	}
	return err
}

func streamStatus(err error) error {
	if errors.Is(err, positionstream.ErrSlowSubscriber) {
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	return status.Error(codes.Unavailable, err.Error())
}
