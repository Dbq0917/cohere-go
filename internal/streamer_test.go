package internal

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/cohere-ai/cohere-go/v2/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type streamerTestMessage struct {
	Content string `json:"content"`
}

type streamerUnexpectedEOFReader struct {
	reader io.Reader
}

func (r *streamerUnexpectedEOFReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if err == io.EOF {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

type streamerSequenceClient struct {
	calls       int
	resumeIDs   []string
	requestURLs []string
}

func (c *streamerSequenceClient) Do(req *http.Request) (*http.Response, error) {
	c.calls++
	c.resumeIDs = append(c.resumeIDs, req.Header.Get("Last-Event-ID"))
	c.requestURLs = append(c.requestURLs, req.URL.String())
	if c.calls == 1 {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body: io.NopCloser(&streamerUnexpectedEOFReader{
				reader: strings.NewReader("id: 1\nretry: 0\ndata: {\"content\":\"first\"}\n\n"),
			}),
		}, nil
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body: io.NopCloser(strings.NewReader(
			"id: 1\ndata: {\"content\":\"replayed\"}\n\n" +
				"id: 2\ndata: {\"content\":\"second\"}\n\n" +
				"data: [DONE]\n\n",
		)),
	}, nil
}

func TestStreamerReconnectsWithLastEventID(t *testing.T) {
	client := &streamerSequenceClient{}
	streamer := NewStreamer[streamerTestMessage](NewCaller(&CallerParams{Client: client}))

	stream, err := streamer.Stream(context.Background(), &StreamParams{
		URL:          "http://example.com/chat",
		Method:       http.MethodPost,
		Headers:      http.Header{"Content-Type": []string{"application/json"}},
		Request:      map[string]string{"message": "hello"},
		Terminator:   "[DONE]",
		Format:       core.StreamFormatSSE,
		ErrorDecoder: NewErrorDecoder(nil),
	})
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()

	event, err := stream.RecvEvent()
	require.NoError(t, err)
	assert.Equal(t, "first", event.Data.Content)

	event, err = stream.RecvEvent()
	require.NoError(t, err)
	assert.Equal(t, "second", event.Data.Content)
	assert.Equal(t, "2", event.ID)
	assert.Equal(t, 2, client.calls)
	assert.Equal(t, []string{"", "1"}, client.resumeIDs)
}
