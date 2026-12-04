package forwarder

import (
	"context"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type contextKey string

func TestEnvelope(t *testing.T) {
	expectedUUID := watermill.NewUUID()
	expectedPayload := message.Payload("msg content")
	expectedMetadata := message.Metadata{"key": "value"}
	expectedDestinationTopic := "dest_topic"

	ctx := context.WithValue(context.Background(), contextKey("key"), "value")

	msg := message.NewMessage(expectedUUID, expectedPayload)
	msg.Metadata = expectedMetadata
	msg.SetContext(ctx)

	wrappedMsg, err := wrapMessageInEnvelope(expectedDestinationTopic, msg)
	require.NoError(t, err)
	require.NotNil(t, wrappedMsg)
	v, ok := wrappedMsg.Context().Value(contextKey("key")).(string)
	require.True(t, ok)
	require.Equal(t, "value", v)

	destinationTopic, unwrappedMsg, err := unwrapMessageFromEnvelope(wrappedMsg)
	require.NoError(t, err)
	require.NotNil(t, unwrappedMsg)
	assert.Equal(t, expectedUUID, unwrappedMsg.UUID)
	assert.Equal(t, expectedPayload, unwrappedMsg.Payload)
	assert.Equal(t, expectedMetadata, unwrappedMsg.Metadata)
	assert.Equal(t, expectedDestinationTopic, destinationTopic)

	v, ok = unwrappedMsg.Context().Value(contextKey("key")).(string)
	require.True(t, ok)
	require.Equal(t, "value", v)
}

func TestUnwrapEnvelope(t *testing.T) {
	expectedUUID := watermill.NewUUID()
	expectedPayload := message.Payload("msg content")
	expectedMetadata := message.Metadata{"key": "value"}
	expectedDestinationTopic := "dest_topic"

	msg := message.NewMessage(expectedUUID, expectedPayload)
	msg.Metadata = expectedMetadata

	wrappedMsg, err := wrapMessageInEnvelope(expectedDestinationTopic, msg)
	require.NoError(t, err)
	require.NotNil(t, wrappedMsg)

	topic, unwrappedMsg, err := UnwrapEnvelope(wrappedMsg.Payload)
	require.NoError(t, err)
	require.NotNil(t, unwrappedMsg)

	assert.Equal(t, expectedDestinationTopic, topic)
	assert.Equal(t, expectedUUID, unwrappedMsg.UUID)
	assert.Equal(t, expectedPayload, unwrappedMsg.Payload)
	assert.Equal(t, expectedMetadata, unwrappedMsg.Metadata)
}

func TestUnwrapEnvelope_invalid(t *testing.T) {
	testCases := []struct {
		Name    string
		Payload []byte
	}{
		{
			Name:    "not_a_json",
			Payload: []byte("not a json"),
		},
		{
			Name:    "missing_destination_topic",
			Payload: []byte(`{"uuid":"80e5a419-efe9-4d10-b95f-ed488a85e56b","payload":"bXNnIGNvbnRlbnQ=","metadata":{"key":"value"}}`),
		},
	}

	for i := range testCases {
		tc := testCases[i]

		t.Run(tc.Name, func(t *testing.T) {
			topic, msg, err := UnwrapEnvelope(tc.Payload)
			assert.Error(t, err)
			assert.Empty(t, topic)
			assert.Nil(t, msg)
		})
	}
}
