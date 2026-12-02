package internal

import (
	"context"
	"net/http"
	"net/url"

	"github.com/cohere-ai/cohere-go/v2/core"
)

const (
	// DefaultDataPrefix is the default prefix used for SSE streaming.
	DefaultSSEDataPrefix = "data: "

	// DefaultTerminator is the default terminator used for SSE streaming.
	DefaultSSETerminator = "[DONE]"
)

// Streamer calls APIs and streams responses using a *Stream.
type Streamer[T any] struct {
	client  HTTPClient
	retrier *Retrier
}

// NewStreamer returns a new *Streamer backed by the given caller's HTTP client.
func NewStreamer[T any](caller *Caller) *Streamer[T] {
	return &Streamer[T]{
		client:  caller.client,
		retrier: caller.retrier,
	}
}

// StreamParams represents the parameters used to issue an API streaming call.
type StreamParams struct {
	URL                string
	Method             string
	Prefix             string
	Delimiter          string
	Terminator         string
	MaxAttempts        uint
	MaxReconnects      uint
	LastEventID        string
	Headers            http.Header
	BodyProperties     map[string]interface{}
	QueryParameters    url.Values
	Client             HTTPClient
	Request            interface{}
	ErrorDecoder       ErrorDecoder
	Format             core.StreamFormat
	EventDiscriminator string
	MaxBufSize         int
}

// Stream issues an API streaming call according to the given stream parameters.
func (s *Streamer[T]) Stream(ctx context.Context, params *StreamParams) (*core.Stream[T], error) {
	url := buildURL(params.URL, params.QueryParameters)
	if params.Headers == nil {
		params.Headers = make(http.Header)
	}
	initialEventID := params.LastEventID
	if initialEventID == "" {
		initialEventID = params.Headers.Get("Last-Event-ID")
	}
	if params.LastEventID != "" {
		params.Headers.Set("Last-Event-ID", params.LastEventID)
	}
	req, err := newRequest(
		ctx,
		url,
		params.Method,
		params.Headers,
		params.Request,
		params.BodyProperties,
	)
	if err != nil {
		return nil, err
	}

	// If the call has been cancelled, don't issue the request.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	client := s.client
	if params.Client != nil {
		// Use the HTTP client scoped to the request.
		client = params.Client
	}

	var retryOptions []RetryOption
	if params.MaxAttempts > 0 {
		retryOptions = append(retryOptions, WithMaxAttempts(params.MaxAttempts))
	}

	resp, err := s.retrier.Run(
		client.Do,
		req,
		params.ErrorDecoder,
		retryOptions...,
	)
	if err != nil {
		return nil, err
	}

	// Check if the call was cancelled before we return the error
	// associated with the call and/or unmarshal the response data.
	if err := ctx.Err(); err != nil {
		defer func() { _ = resp.Body.Close() }()
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer func() { _ = resp.Body.Close() }()
		return nil, decodeError(resp, params.ErrorDecoder)
	}

	var opts []core.StreamOption
	if params.Delimiter != "" {
		opts = append(opts, core.WithDelimiter(params.Delimiter))
	}
	if params.Prefix != "" {
		opts = append(opts, core.WithPrefix(params.Prefix))
	}
	if params.Terminator != "" {
		opts = append(opts, core.WithTerminator(params.Terminator))
	}
	if params.Format != core.StreamFormatEmpty {
		opts = append(opts, core.WithFormat(params.Format))
	}
	if params.EventDiscriminator != "" {
		opts = append(opts, core.WithEventDiscriminator(params.EventDiscriminator))
	}
	if params.MaxBufSize > 0 {
		opts = append(opts, core.WithMaxBufSize(params.MaxBufSize))
	}
	if initialEventID != "" {
		opts = append(opts, core.WithLastEventID(initialEventID))
	}
	if params.MaxReconnects > 0 {
		opts = append(opts, core.WithMaxReconnects(params.MaxReconnects))
	}
	if params.Format == core.StreamFormatSSE {
		opts = append(opts, core.WithReconnect(func(reconnectCtx context.Context, lastEventID string) (*http.Response, error) {
			reconnectHeaders := params.Headers.Clone()
			if lastEventID != "" {
				reconnectHeaders.Set("Last-Event-ID", lastEventID)
			} else {
				reconnectHeaders.Del("Last-Event-ID")
			}
			reconnectReq, err := newRequest(
				reconnectCtx,
				url,
				params.Method,
				reconnectHeaders,
				params.Request,
				params.BodyProperties,
			)
			if err != nil {
				return nil, err
			}
			if err := reconnectCtx.Err(); err != nil {
				return nil, err
			}
			resp, err := s.retrier.Run(
				client.Do,
				reconnectReq,
				params.ErrorDecoder,
				retryOptions...,
			)
			if err != nil {
				return nil, err
			}
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				defer func() { _ = resp.Body.Close() }()
				return nil, decodeError(resp, params.ErrorDecoder)
			}
			return resp, nil
		}))
	}

	return core.NewStream[T](ctx, resp, opts...), nil
}
