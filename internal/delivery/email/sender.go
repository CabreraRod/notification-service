// Package email delivers notifications over SMTP.
package email

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net"
	"net/smtp"
	"net/textproto"
	"strings"
	"time"

	"notification-service/internal/delivery"
	"notification-service/internal/store"
)

// DefaultTimeout bounds one SMTP conversation end to end.
const DefaultTimeout = 10 * time.Second

// ErrInvalidMessage means the notification cannot be turned into a valid
// email; retrying will not help.
var ErrInvalidMessage = errors.New("invalid email message")

// Sender delivers notifications to an SMTP server (Mailpit locally).
type Sender struct {
	addr    string
	from    string
	timeout time.Duration
}

// NewSender returns a Sender for the SMTP server at addr ("host:port").
// A zero timeout means DefaultTimeout.
func NewSender(addr, from string, timeout time.Duration) *Sender {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	return &Sender{addr: addr, from: from, timeout: timeout}
}

// Deliver sends one email. The Message-ID and X-Notification-Id headers are
// derived from the notification id, so they are identical on every retry and
// a receiving system can recognise a duplicate.
func (s *Sender) Deliver(ctx context.Context, n store.Notification) delivery.Result {
	start := time.Now()
	err := s.send(ctx, n)
	return delivery.Result{Outcome: Classify(err), Err: err, Duration: time.Since(start)}
}

func (s *Sender) send(ctx context.Context, n store.Notification) error {
	msg, err := BuildMessage(s.from, n)
	if err != nil {
		return err
	}

	// net/smtp.SendMail has no timeout, so dial ourselves and put a deadline
	// on the connection that covers the whole conversation.
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)

	host, _, _ := net.SplitHostPort(s.addr)
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		_ = conn.Close()
		return err
	}
	defer c.Close()

	if err := c.Mail(s.from); err != nil {
		return fmt.Errorf("MAIL FROM: %w", err)
	}
	if err := c.Rcpt(n.Recipient); err != nil {
		return fmt.Errorf("RCPT TO: %w", err)
	}
	w, err := c.Data()
	if err != nil {
		return fmt.Errorf("DATA: %w", err)
	}
	if _, err := w.Write(msg); err != nil {
		return fmt.Errorf("DATA write: %w", err)
	}
	if err := w.Close(); err != nil { // the server accepts or rejects the message here
		return fmt.Errorf("DATA end: %w", err)
	}
	// The message is accepted. A failing QUIT must not turn that into a retry
	// (which would send the email again), so its error is ignored.
	_ = c.Quit()
	return nil
}

// BuildMessage renders the RFC 5322 message for n. The payload must have
// string fields "subject" and "body" (the API validates this on intake).
func BuildMessage(from string, n store.Notification) ([]byte, error) {
	var p struct {
		Subject string `json:"subject"`
		Body    string `json:"body"`
	}
	if err := json.Unmarshal(n.Payload, &p); err != nil {
		return nil, fmt.Errorf("%w: payload: %w", ErrInvalidMessage, err)
	}
	// A CR or LF in a header value would let the payload inject headers
	// (for example a Bcc). Reject instead of trying to clean it.
	for _, v := range []string{from, n.Recipient, p.Subject} {
		if strings.ContainsAny(v, "\r\n") {
			return nil, fmt.Errorf("%w: line break in header value", ErrInvalidMessage)
		}
	}

	var b bytes.Buffer
	header := func(k, v string) { fmt.Fprintf(&b, "%s: %s\r\n", k, v) }
	header("From", from)
	header("To", n.Recipient)
	header("Subject", mime.QEncoding.Encode("utf-8", p.Subject))
	header("Date", time.Now().UTC().Format(time.RFC1123Z))
	header("Message-ID", "<"+n.ID.String()+"@notification-service>")
	header("X-Notification-Id", n.ID.String())
	header("MIME-Version", "1.0")
	header("Content-Type", `text/plain; charset="utf-8"`)
	header("Content-Transfer-Encoding", "8bit")
	b.WriteString("\r\n")
	b.WriteString(strings.ReplaceAll(strings.ReplaceAll(p.Body, "\r\n", "\n"), "\n", "\r\n"))
	return b.Bytes(), nil
}

// Classify maps an SMTP outcome to delivery.Outcome:
//
//	nil                                  Success
//	invalid message, SMTP 5xx reply      Permanent (the server said no for good)
//	SMTP 4xx reply, network/timeout      Retryable
func Classify(err error) delivery.Outcome {
	if err == nil {
		return delivery.Success
	}
	if errors.Is(err, ErrInvalidMessage) {
		return delivery.Permanent
	}
	var reply *textproto.Error
	if errors.As(err, &reply) && reply.Code >= 500 {
		return delivery.Permanent
	}
	return delivery.Retryable
}
