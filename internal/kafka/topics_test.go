package kafka

import (
	"reflect"
	"testing"
)

func TestDefaultTopics(t *testing.T) {
	got := DefaultTopics(3)
	want := []TopicSpec{
		{Name: "notifications.dispatch", Partitions: 12},
		{Name: "notifications.retry.1", Partitions: 3},
		{Name: "notifications.retry.2", Partitions: 3},
		{Name: "notifications.retry.3", Partitions: 3},
		{Name: "notifications.dlq", Partitions: 1},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}

func TestRetryTopic(t *testing.T) {
	if got := RetryTopic(2); got != "notifications.retry.2" {
		t.Fatalf("got %q", got)
	}
}
