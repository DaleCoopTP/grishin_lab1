package kafka

import (
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type recordHeaders struct {
	record *kgo.Record
}

func (c recordHeaders) Get(key string) string {
	for _, header := range slices.Backward(c.record.Headers) {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}

func (c recordHeaders) Set(key, value string) {
	c.delete(key)
	c.record.Headers = append(c.record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c recordHeaders) delete(key string) {
	c.record.Headers = slices.DeleteFunc(c.record.Headers, func(header kgo.RecordHeader) bool { return header.Key == key })
}

func (c recordHeaders) Keys() []string {
	keys := make([]string, 0, len(c.record.Headers))
	for _, header := range c.record.Headers {
		keys = append(keys, header.Key)
	}
	return keys
}

func destination(topic string) trace.SpanStartOption {
	return trace.WithAttributes(attribute.String("messaging.destination.name", topic))
}
