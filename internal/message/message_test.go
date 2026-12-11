package message

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestEncodeDecode_RoundTrip(t *testing.T) {
	in := Message{NotificationID: uuid.New(), Attempt: 3}
	out, err := Decode(in.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if out != in {
		t.Fatalf("got %+v, want %+v", out, in)
	}
}

// The relay, the worker and the retry/DLQ topics share this format, and
// records outlive deploys: a renamed field would strand every message already
// in Kafka.
func TestEncode_WireFormat(t *testing.T) {
	id := uuid.MustParse("51b9862c-2a95-4f8d-a016-58d31a4ac8a3")
	got := string(Message{NotificationID: id, Attempt: 2}.Encode())
	want := `{"notification_id":"51b9862c-2a95-4f8d-a016-58d31a4ac8a3","attempt":2}`
	if got != want {
		t.Fatalf("Encode = %s, want %s", got, want)
	}
}

func TestDecode_Rejects(t *testing.T) {
	id := uuid.NewString()
	cases := map[string]string{
		"not JSON":          `notification`,
		"empty":             ``,
		"wrong type":        `{"notification_id":"` + id + `","attempt":"1"}`,
		"bad uuid":          `{"notification_id":"nope","attempt":1}`,
		"nil uuid":          `{"notification_id":"00000000-0000-0000-0000-000000000000","attempt":1}`,
		"missing id":        `{"attempt":1}`,
		"attempt zero":      `{"notification_id":"` + id + `","attempt":0}`,
		"negative attempt":  `{"notification_id":"` + id + `","attempt":-1}`,
		"missing attempt":   `{"notification_id":"` + id + `"}`,
		"JSON but an array": `[1,2]`,
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			m, err := Decode([]byte(value))
			if err == nil {
				t.Fatalf("Decode(%s) = %+v, want an error", value, m)
			}
			if !strings.HasPrefix(err.Error(), "decode dispatch message") {
				t.Errorf("error %q does not say what failed", err)
			}
		})
	}
}

func TestDecode_IgnoresUnknownFields(t *testing.T) {
	// A newer relay may add fields; an older worker still has to read the record.
	id := uuid.New()
	m, err := Decode([]byte(`{"notification_id":"` + id.String() + `","attempt":1,"priority":"high"}`))
	if err != nil {
		t.Fatal(err)
	}
	if m.NotificationID != id || m.Attempt != 1 {
		t.Fatalf("got %+v", m)
	}
}
