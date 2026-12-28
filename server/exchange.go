package server

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
)

// ServeHTTP refuses every request without the password before it looks at anything else in it.
func (s *session) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if !s.requests.begin() {
		panic(http.ErrAbortHandler) // The connection is closed already, so nobody waits for an answer.
	}
	defer s.requests.end()
	exchange := newExchange(s, writer, request)
	defer exchange.abandonBody()
	defer s.reportPanic(request)
	if !s.password.isIn(request) {
		s.summary.add(wrongPassword, request.RemoteAddr)
		connectionOf(request).refuse()
		exchange.refuse()
		return
	}
	connectionOf(request).trust()
	exchange.wait()
	if err := s.answer(exchange); err != nil {
		exchange.fail(exchange.problemOf(err))
	}
}

// serverError returns the kind of an error for the log. It has only the part of the text that comes from the system, such as
// "no space left on device", because the rest could have the content of a document in it.
func serverError(code string, err error) kind {
	failed := kind{level: slog.LevelError, message: "could not answer requests because of errors on this side", code: code}
	var cause syscall.Errno
	if errors.As(err, &cause) {
		failed.cause = cause.Error()
	}
	return failed
}

// reportPanic writes to the log where a panic happened, but not its text, which could have the content of a document in it.
// Then it lets net/http break off the answer, so that the client gets an error. Without reportPanic, nobody would notice:
// net/http goes on after a panic and writes it only to its ErrorLog.
func (s *session) reportPanic(request *http.Request) {
	reason := recover()
	if reason == nil {
		return
	}
	if reason != http.ErrAbortHandler {
		s.config.Log.Error("a request ended with a panic, which is a mistake in the program",
			"path", request.URL.Path, "type", fmt.Sprintf("%T", reason), "stack", string(debug.Stack()))
	}
	panic(http.ErrAbortHandler)
}

// exchange is a request and its answer.
type exchange struct {
	session    *session
	writer     http.ResponseWriter
	request    *http.Request
	controller *http.ResponseController
	// bodyEnded says that nothing of the request is left to read.
	bodyEnded bool
}

func newExchange(session *session, writer http.ResponseWriter, request *http.Request) *exchange {
	return &exchange{
		session:    session,
		writer:     writer,
		request:    request,
		controller: http.NewResponseController(writer),
		bodyEnded:  request.ContentLength == 0,
	}
}

// problemOf returns what the client gets for err, and counts it for the log if the reason is on this side.
func (e *exchange) problemOf(err error) (status int, problem protocol.Problem) {
	status, problem = protocol.ProblemOf(err)
	if status >= http.StatusInternalServerError {
		e.session.summary.add(serverError(problem.Code, err), e.request.RemoteAddr)
	}
	return status, problem
}

// refuse answers a request without the right password, and ends the connection. The answer does not depend on the request.
func (e *exchange) refuse() {
	header := e.writer.Header()
	header.Set("Connection", "close")
	header.Set("WWW-Authenticate", `Basic realm="opendivdb", charset="UTF-8"`)
	e.fail(protocol.ProblemOf(protocol.ErrWrongPassword))
}

// wait takes back the time limit that net/http has set for the answer. It counts only when there is something to send.
func (e *exchange) wait() {
	_ = e.controller.SetWriteDeadline(time.Time{})
}

func (e *exchange) limitReading() {
	_ = e.controller.SetReadDeadline(time.Now().Add(longestPause))
}

func (e *exchange) limitWriting() {
	_ = e.controller.SetWriteDeadline(time.Now().Add(longestStandstill))
}

// breakOff ends the answer at once, also if it is waiting for a client that does not read. Another goroutine can call it, but only
// until the request has been answered.
func (e *exchange) breakOff() {
	if e.request.ProtoMajor == 1 {
		// The connection has no other requests. net/http would try for 5 seconds to say goodbye to the client.
		connectionOf(e.request).Close()
		return
	}
	// For a time in the past, HTTP/2 resets the stream. No later limit takes that back.
	_ = e.controller.SetWriteDeadline(time.Unix(1, 0))
}

// abandonBody is called before an answer and at the end, also after a panic. With HTTP/1.1, net/http would otherwise wait for
// the rest of the body, to use the connection again. That could take longer than the answer may take, or last for ever.
func (e *exchange) abandonBody() {
	if !e.bodyEnded {
		_ = e.controller.SetReadDeadline(time.Now())
	}
}

// body returns what reads the body of the request. It fails with ErrTooLarge after limit bytes, and with ErrInvalidMessage if
// the body is cut or nothing arrives for a while.
func (e *exchange) body(limit int64) io.Reader {
	return &body{exchange: e, content: http.MaxBytesReader(e.writer, e.request.Body, limit), limit: limit}
}

type body struct {
	exchange *exchange
	content  io.Reader
	limit    int64
}

func (b *body) Read(buffer []byte) (int, error) {
	b.exchange.limitReading()
	count, err := b.content.Read(buffer)
	var tooLarge *http.MaxBytesError
	switch {
	case err == nil:
	case err == io.EOF:
		b.exchange.bodyEnded = true
	case errors.As(err, &tooLarge):
		err = fmt.Errorf("%w: at most %d bytes are allowed", protocol.ErrTooLarge, b.limit)
	default:
		err = fmt.Errorf("%w: the body is not complete: %w", protocol.ErrInvalidMessage, err)
	}
	return count, err
}

// send answers with a message. It returns an error only if the message cannot be sent at all and nothing was sent yet.
func (e *exchange) send(message any) error {
	return e.sendWithStatus(http.StatusOK, message)
}

func (e *exchange) sendWithStatus(status int, message any) error {
	e.writer.Header().Set("Content-Type", "application/json")
	answer := &answerWriter{exchange: e, status: status}
	if err := protocol.Encode(answer, message); err != nil && !answer.started {
		return err
	}
	// Any other error means that the connection is broken, which the client notices itself.
	return nil
}

// sendNothing answers that everything went well.
func (e *exchange) sendNothing() {
	e.limitWriting()
	e.writer.WriteHeader(http.StatusNoContent)
}

func (e *exchange) fail(status int, problem protocol.Problem) {
	_ = e.sendWithStatus(status, protocol.Failure{Problem: problem}) // A problem can always be encoded.
}

// largestStep is how much is written at once at most, so that progress on a slow connection is seen in time.
const largestStep = 4 << 10

// answerWriter writes the body of an answer, for as long as it takes, but only as long as the client goes on reading.
type answerWriter struct {
	*exchange
	status int
	// started says that the status was sent, and broken that the client cannot get the rest.
	started, broken bool
}

func (w *answerWriter) start() {
	w.started = true
	w.abandonBody()
	w.limitWriting()
	w.writer.WriteHeader(w.status)
}

func (w *answerWriter) Write(content []byte) (int, error) {
	if !w.started {
		w.start()
	}
	written := 0
	for written < len(content) {
		w.limitWriting()
		count, err := w.writer.Write(content[written:min(len(content), written+largestStep)])
		written += count
		if err != nil {
			w.broken = true
			return written, err
		}
	}
	return written, nil
}
