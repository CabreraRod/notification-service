package email

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"notification-service/internal/delivery"
	"notification-service/internal/store"
)

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want delivery.Outcome
	}{
		{"nil", nil, delivery.Success},
		{"550 mailbox unavailable", &textproto.Error{Code: 550, Msg: "no such user"}, delivery.Permanent},
		{"553 bad address", &textproto.Error{Code: 553, Msg: "bad"}, delivery.Permanent},
		{"421 service unavailable", &textproto.Error{Code: 421, Msg: "try later"}, delivery.Retryable},
		{"451 local error", &textproto.Error{Code: 451, Msg: "later"}, delivery.Retryable},
		{"connection refused", &net.OpError{Op: "dial", Err: errors.New("refused")}, delivery.Retryable},
		{"deadline", context.DeadlineExceeded, delivery.Retryable},
		{"invalid message", ErrInvalidMessage, delivery.Permanent},
		{"wrapped 550", errors.Join(errors.New("rcpt"), &textproto.Error{Code: 550}), delivery.Permanent},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.err); got != tc.want {
				t.Fatalf("Classify(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func emailNotification(payload string) store.Notification {
	return store.Notification{
		ID:        uuid.MustParse("6f1c7a52-6a4e-4d3b-9a43-6f43a8a39c11"),
		Channel:   store.ChannelEmail,
		Recipient: "user@example.test",
		Payload:   json.RawMessage(payload),
	}
}

func TestBuildMessage_Headers(t *testing.T) {
	msg, err := BuildMessage("noreply@notification-service.local", emailNotification(`{"subject":"Hi","body":"line1\nline2"}`))
	if err != nil {
		t.Fatal(err)
	}
	s := string(msg)
	for _, want := range []string{
		"From: noreply@notification-service.local\r\n",
		"To: user@example.test\r\n",
		"Subject: Hi\r\n",
		"Message-ID: <6f1c7a52-6a4e-4d3b-9a43-6f43a8a39c11@notification-service>\r\n",
		"X-Notification-Id: 6f1c7a52-6a4e-4d3b-9a43-6f43a8a39c11\r\n",
		"\r\n\r\nline1\r\nline2",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("message missing %q:\n%s", want, s)
		}
	}
}

func TestBuildMessage_RejectsHeaderInjection(t *testing.T) {
	_, err := BuildMessage("noreply@x.test", emailNotification(`{"subject":"hi\r\nBcc: x@y.test","body":"b"}`))
	if !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("want ErrInvalidMessage, got %v", err)
	}
}

func TestBuildMessage_EncodesNonASCIISubject(t *testing.T) {
	msg, err := BuildMessage("noreply@x.test", emailNotification(`{"subject":"Olá","body":"b"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(msg), "Subject: =?utf-8?q?Ol=C3=A1?=\r\n") {
		t.Fatalf("subject not RFC 2047 encoded:\n%s", msg)
	}
}

func TestSender_ConnectionRefused_Retryable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens here now

	res := NewSender(addr, "noreply@x.test", 0).Deliver(context.Background(), emailNotification(`{"subject":"s","body":"b"}`))
	if res.Outcome != delivery.Retryable || res.Err == nil {
		t.Fatalf("result = %+v", res)
	}
}

// fakeSMTP accepts one message, then drops the connection when the client
// says QUIT instead of answering 221, like a server that is shutting down.
func fakeSMTP(t *testing.T) (addr string, accepted <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	done := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		tp := textproto.NewConn(conn)
		_ = tp.PrintfLine("220 fake ESMTP")
		inData := false
		for {
			line, err := tp.ReadLine()
			if err != nil {
				return
			}
			switch {
			case inData:
				if line == "." {
					inData = false
					_ = tp.PrintfLine("250 queued")
					close(done)
				}
			case strings.HasPrefix(line, "EHLO"), strings.HasPrefix(line, "HELO"),
				strings.HasPrefix(line, "MAIL"), strings.HasPrefix(line, "RCPT"):
				_ = tp.PrintfLine("250 ok")
			case line == "DATA":
				inData = true
				_ = tp.PrintfLine("354 go ahead")
			case line == "QUIT":
				return // drop the connection without a 221
			}
		}
	}()
	return ln.Addr().String(), done
}

// Regression: a QUIT failure after the server accepted the message was
// reported as a retryable error, so an accepted email was sent again.
func TestSender_AcceptedThenQuitFails_IsSuccess(t *testing.T) {
	addr, accepted := fakeSMTP(t)

	res := NewSender(addr, "noreply@x.test", 2*time.Second).Deliver(context.Background(),
		emailNotification(`{"subject":"s","body":"b"}`))

	select {
	case <-accepted:
	default:
		t.Fatal("fake server never accepted the message")
	}
	if res.Outcome != delivery.Success || res.Err != nil {
		t.Fatalf("result = %+v; the server accepted the message, so this is a success", res)
	}
}
